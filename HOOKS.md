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

Retained 756 historical I1 sites. The 5279 I2 edits below require fresh controls at integration. No historical kill establishes a current pass.

Run `python -B -m i2.hook_merge --check` after preparing the pinned dependency. Run named Python IDs with `python -I -B i1/hooks.py NEW_DIRECTORY ID ...`. The JSON register carries the complete dependency table.

| ID | Owner | Site | Class | Assertion |
|---|---|---|---|---|
| `int2a_availability` | INT2A | i2/capture/integrate.py:156 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_availability` |
| `int2a_burst` | INT2A | i2/integration.py:145 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_burst` |
| `int2a_caps` | INT2A | i2/capture/storage.py:38 | engineering_acceptance | `i2.tests.integration.test_link.Bridge.test_caps` |
| `int2a_carrier` | INT2A | i2/integration.py:127 | engineering_acceptance | `i2.tests.integration.test_link.Bridge.test_carrier` |
| `int2a_closed` | INT2A | i2/capture/integrate.py:1384 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_cost` | INT2A | i2/integration.py:296 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_cost` |
| `int2a_cut` | INT2A | i2/capture/integrate.py:1101 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_coverage` |
| `int2a_denial` | INT2A | i2/integration.py:173 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_meter` |
| `int2a_fifo` | INT2A | i2/capture/integrate.py:969 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_raw_joins` |
| `int2a_first` | INT2A | i2/integration.py:390 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_first` |
| `int2a_handoff` | INT2A | i2/capture/integrate.py:1319 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_raw_joins` |
| `int2a_ingress` | INT2A | moq-transport/src/session/wiring.rs:858 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_io_join` | INT2A | i2/capture/integrate.py:1381 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_leases` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:282 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_lookup` | INT2A | i2/capture/integrate.py:1410 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_meter` | INT2A | i2/integration.py:181 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_meter` |
| `int2a_monitor` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:533 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_owner` | INT2A | i2/capture/integrate.py:1200 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_raw_joins` |
| `int2a_panel` | INT2A | i2/integration.py:274 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_panel` |
| `int2a_physical` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:344 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_prebind` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:306 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_projection` | INT2A | i2/integration.py:232 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_analysis` |
| `int2a_proxy` | INT2A | i2/integration.py:74 | engineering_acceptance | `i2.tests.integration.test_link.Bridge.test_virtual_proxy` |
| `int2a_publication` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:343 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_reader` | INT2A | i2/capture/integrate.py:834 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_raw_joins` |
| `int2a_removal` | INT2A | i2/capture/integrate.py:1333 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_raw_joins` |
| `int2a_replay` | INT2A | i2/replay/work.py:401 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_owners` |
| `int2a_report_fifo` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:142 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_report_id` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:128 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_report_join` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/data.rs:51 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_setup` | INT2A | i2/capture/integrate.py:1375 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_socket` | INT2A | i2/integration.py:110 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_socket` |
| `int2a_span` | INT2A | i2/capture/integrate.py:1407 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_sub_job` | INT2A | i2/capture/integrate.py:1328 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_raw_joins` |
| `int2a_terminal` | INT2A | i2/capture/integrate.py:1400 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_tick` | INT2A | skew-moq-spike/src/bin/i1_role/integrated/data.rs:84 | engineering_acceptance | `integrated::tests::all_arms` |
| `int2a_validator` | INT2A | i2/capture/integrate.py:1388 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `int2a_visible` | INT2A | i2/capture/integrate.py:1415 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reader_links` |
| `intfix2_anchor` | INT_FIX2 | moq-transport/src/i1/dispatch/relay.rs:206 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix2_append` | INT_FIX2 | i2/replay/meter.py:198 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_append_race` |
| `intfix2_aux` | INT_FIX2 | i2/capture/loss.py:68 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_auxiliary` |
| `intfix2_cached` | INT_FIX2 | moq-transport/src/i1/dispatch/choice.rs:169 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix2_codec` | INT_FIX2 | moq-transport/src/i1/queue.rs:39 | engineering_acceptance | `lossless_frames` |
| `intfix2_control` | INT_FIX2 | i2/capture/integrate.py:408 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_unpaired_response` |
| `intfix2_fan_in` | INT_FIX2 | i2/capture/burst.py:68 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_bounds` |
| `intfix2_fifo` | INT_FIX2 | i2/capture/integrate.py:227 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_control_prefixes` |
| `intfix2_flight` | INT_FIX2 | i2/capture/burst.py:65 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_role_envelopes` |
| `intfix2_hold` | INT_FIX2 | i2/replay/loss.py:18 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_local` |
| `intfix2_loss_clock` | INT_FIX2 | moq-transport/src/i1/record.rs:195 | engineering_acceptance | `w4_stalled` |
| `intfix2_lower` | INT_FIX2 | moq-transport/src/session/wiring/sub/relay.rs:214 | engineering_acceptance | `metered_reentry` |
| `intfix2_monitor` | INT_FIX2 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:246 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix2_owner` | INT_FIX2 | i2/capture/integrate.py:1250 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_retiring_monitor` |
| `intfix2_poll_ref` | INT_FIX2 | i2/replay/meter.py:207 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_append_race` |
| `intfix2_poll_totals` | INT_FIX2 | i2/capture/burst.py:86 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_bounds` |
| `intfix2_proxy` | INT_FIX2 | skew-moq-spike/src/bin/i2_proxy/link.rs:110 | engineering_acceptance | `sticky_proxy_loss` |
| `intfix2_reader` | INT_FIX2 | i2/capture/integrate.py:241 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_overlap` |
| `intfix2_retirement` | INT_FIX2 | moq-transport/src/session/wiring/sub/mod.rs:262 | engineering_acceptance | `maximum_churn` |
| `intfix2_scope` | INT_FIX2 | i2/capture/loss.py:34 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_local` |
| `intfix2_suffix_count` | INT_FIX2 | i2/capture/storage.py:194 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_local` |
| `intfix2_terminal` | INT_FIX2 | i2/replay/timing.py:148 | engineering_acceptance | `i2.tests.replay.test_join.Joined.test_terminal_without_index` |
| `intfix2_tick` | INT_FIX2 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:286 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix3_child` | INT_FIX3 | i2/capture/integrate.py:1294 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_sub_integrity` |
| `intfix3_closed` | INT_FIX3 | i2/capture/integrate.py:980 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `intfix3_cohort` | INT_FIX3 | i2/replay/work.py:356 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_reverse` |
| `intfix3_cut` | INT_FIX3 | i2/validity/__init__.py:229 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_tail` |
| `intfix3_dilution` | INT_FIX3 | i2/replay/link.py:104 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_tail` |
| `intfix3_empty_unknown` | INT_FIX3 | i2/cursor.py:166 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_unknown_release` |
| `intfix3_eof_pack` | INT_FIX3 | i2/capture/burst.py:29 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_terminal_pack` |
| `intfix3_generator` | INT_FIX3 | skew-moq-spike/src/bin/i1_role/media.rs:31 | engineering_acceptance | `cancelled_generator_is_collected` |
| `intfix3_history` | INT_FIX3 | i2/validity/__init__.py:350 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_history` |
| `intfix3_join_reason` | INT_FIX3 | i2/replay/sub.py:431 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_join_reason` |
| `intfix3_leases` | INT_FIX3 | i2/capture/integrate.py:1291 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_sub_integrity` |
| `intfix3_loss_replay` | INT_FIX3 | i2/integration.py:234 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_production_prefix` |
| `intfix3_offer` | INT_FIX3 | i2/capture/integrate.py:590 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_sub_integrity` |
| `intfix3_ordinal` | INT_FIX3 | moq-transport/src/session/wiring/sub/relay.rs:174 | engineering_acceptance | `queued_fence_ordinals` |
| `intfix3_permission` | INT_FIX3 | i2/capture/integrate.py:1276 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_sub_integrity` |
| `intfix3_progress` | INT_FIX3 | i2/analysis/cost.py:382 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_control_bins` |
| `intfix3_publication` | INT_FIX3 | i2/capture/integrate.py:568 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_sub_integrity` |
| `intfix3_reset` | INT_FIX3 | i2/replay/work.py:116 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_reset` |
| `intfix3_span` | INT_FIX3 | moq-transport/src/i1/queue.rs:177 | engineering_acceptance | `combined_shutdown` |
| `intfix3_span_price` | INT_FIX3 | i2/capture/burst.py:95 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_bounds` |
| `intfix3_span_roster` | INT_FIX3 | i2/capture/storage.py:119 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_burst` |
| `intfix3_stops` | INT_FIX3 | i2/capture/integrate.py:1304 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_sub_integrity` |
| `intfix3_terminal` | INT_FIX3 | i2/capture/integrate.py:461 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_control_bins` |
| `intfix3_treatment` | INT_FIX3 | i2/integration.py:216 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_local` |
| `intfix3_typed` | INT_FIX3 | moq-transport/src/session/wiring/sub/relay.rs:418 | engineering_acceptance | `queued_fence_ordinals` |
| `intfix3_wait` | INT_FIX3 | i2/replay/work.py:219 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_wait` |
| `intfix3_writer_role` | INT_FIX3 | i2/replay/meter.py:41 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_closing` |
| `intfix3_writers` | INT_FIX3 | i2/replay/meter.py:41 | engineering_acceptance | `i2.tests.integration.test_final.Final.test_closing` |
| `intfix4_credit` | INT_FIX4 | i2/capture/native.py:52 | engineering_acceptance | `i2.tests.integration.test_selective.Selective.test_prefixes` |
| `intfix4_owner` | INT_FIX4 | i2/capture/integrate.py:1190 | engineering_acceptance | `i2.tests.integration.test_selective.Selective.test_broken_inventory` |
| `intfix4_pair` | INT_FIX4 | i2/capture/survivors.py:27 | engineering_acceptance | `i2.tests.integration.test_selective.Selective.test_failed_pair` |
| `intfix4_pending` | INT_FIX4 | i2/capture/prefixes.py:63 | engineering_acceptance | `i2.tests.integration.test_selective.Selective.test_prefixes` |
| `intfix4_rewind` | INT_FIX4 | i2/capture/prefixes.py:24 | engineering_acceptance | `i2.tests.integration.test_selective.Selective.test_prefixes` |
| `intfix4_shadow` | INT_FIX4 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:249 | engineering_acceptance | `late_shadow_recheck` |
| `intfix_answers` | INT_FIX1 | i2/capture/integrate.py:1264 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_attestation` | INT_FIX1 | i2/replay/__init__.py:240 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `intfix_batch` | INT_FIX1 | i2/capture/storage.py:71 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_simultaneous` |
| `intfix_bin` | INT_FIX1 | i2/analysis/cost.py:250 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_cost` |
| `intfix_cap` | INT_FIX1 | i2/capture/storage.py:39 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_quota` |
| `intfix_checks` | INT_FIX1 | i2/integration.py:263 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_first` |
| `intfix_count` | INT_FIX1 | i2/capture/integrate.py:1244 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_native_corruption` |
| `intfix_dequeued` | INT_FIX1 | i2/replay/work.py:254 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_queued_withdrawal` |
| `intfix_derive` | INT_FIX1 | i2/integration.py:357 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_analysis` |
| `intfix_direction` | INT_FIX1 | i2/integration.py:295 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_cost` |
| `intfix_disposal` | INT_FIX1 | i2/capture/integrate.py:1145 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_meter` |
| `intfix_dispose` | INT_FIX1 | i2/replay/work.py:392 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_queued_withdrawal` |
| `intfix_duration` | INT_FIX1 | i2/cursor.py:163 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `intfix_eligible` | INT_FIX1 | moq-transport/src/session/wiring/sub/relay.rs:147 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix_empty` | INT_FIX1 | i2/cursor.py:165 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `intfix_facts` | INT_FIX1 | i2/integration.py:392 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_first` |
| `intfix_fifo_at` | INT_FIX1 | i2/capture/integrate.py:967 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_native_corruption` |
| `intfix_fifo_binding` | INT_FIX1 | i2/replay/work.py:305 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_terminal_stream` |
| `intfix_fifo_bytes` | INT_FIX1 | i2/capture/integrate.py:967 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_native_corruption` |
| `intfix_fifo_clock` | INT_FIX1 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:141 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix_fifo_order` | INT_FIX1 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:141 | engineering_acceptance | `integrated::tests::all_arms` |
| `intfix_generation` | INT_FIX1 | i2/replay/__init__.py:234 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `intfix_grade` | INT_FIX1 | i2/integration.py:68 | engineering_acceptance | `i2.tests.integration.test_link.Bridge.test_virtual_proxy` |
| `intfix_handed` | INT_FIX1 | i2/capture/integrate.py:1313 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_history` | INT_FIX1 | i2/validity/__init__.py:348 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_setup` |
| `intfix_inventory` | INT_FIX1 | i2/capture/integrate.py:1278 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_isolate` | INT_FIX1 | i2/validity/__init__.py:283 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_proved_isolation` |
| `intfix_join_order` | INT_FIX1 | moq-transport/src/i1/dispatch/relay.rs:68 | engineering_acceptance | `integrated::tests::inclusive_catalogue_latch` |
| `intfix_latch` | INT_FIX1 | moq-transport/src/session/wiring/sub/relay.rs:305 | engineering_acceptance | `integrated::tests::inclusive_catalogue_latch` |
| `intfix_latch_count` | INT_FIX1 | i2/capture/integrate.py:1273 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_native_corruption` |
| `intfix_lease` | INT_FIX1 | i2/replay/work.py:252 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_queued_withdrawal` |
| `intfix_lock` | INT_FIX1 | moq-transport/src/session/wiring/output.rs:202 | engineering_acceptance | `tick_waits_for_meter_inside_admission` |
| `intfix_m6` | INT_FIX1 | i2/replay/meter.py:93 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `intfix_missing_charge` | INT_FIX1 | i2/replay/work.py:257 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_queued_withdrawal` |
| `intfix_observed` | INT_FIX1 | i2/link/suite.py:326 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_post_write_wall` |
| `intfix_overrun` | INT_FIX1 | i2/cursor.py:164 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `intfix_partial` | INT_FIX1 | i2/analysis/cost.py:386 | engineering_acceptance | `i2.tests.analysis.test_accounting.AccountingTest.test_control_targets` |
| `intfix_persistent` | INT_FIX1 | i2/capture/integrate.py:1261 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_physical_limit` | INT_FIX1 | moq-transport/src/session/wiring/output.rs:113 | engineering_acceptance | `persistent_visual_permission_after_meter_wait` |
| `intfix_physical_time` | INT_FIX1 | moq-transport/src/session/wiring/output.rs:175 | engineering_acceptance | `persistent_visual_permission_after_meter_wait` |
| `intfix_post_fence` | INT_FIX1 | i2/replay/work.py:392 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_queued_withdrawal` |
| `intfix_prerequisite` | INT_FIX1 | i2/capture/integrate.py:1271 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_queued` | INT_FIX1 | i2/replay/work.py:255 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_queued_withdrawal` |
| `intfix_raw_poll` | INT_FIX1 | moq-transport/src/session/wiring/output.rs:113 | engineering_acceptance | `revoked_writer_never_invokes_raw` |
| `intfix_registration` | INT_FIX1 | i2/validity/__init__.py:104 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_proved_isolation` |
| `intfix_requested` | INT_FIX1 | i2/capture/integrate.py:631 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_native_corruption` |
| `intfix_reservation` | INT_FIX1 | i2/capture/integrate.py:1281 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_reserve` | INT_FIX1 | i2/capture/storage.py:255 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_quota` |
| `intfix_response` | INT_FIX1 | i2/capture/integrate.py:523 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_reentry` |
| `intfix_retire` | INT_FIX1 | i2/capture/integrate.py:1263 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_omissions` |
| `intfix_revoke` | INT_FIX1 | i2/capture/integrate.py:180 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_writer_end` |
| `intfix_sticky` | INT_FIX1 | i2/capture/storage.py:267 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `intfix_stream` | INT_FIX1 | i2/replay/work.py:294 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_terminal_stream` |
| `intfix_subbin` | INT_FIX1 | i2/analysis/cost.py:196 | engineering_acceptance | `i2.tests.integration.test_accounting.Accounting.test_cost` |
| `intfix_subscribe` | INT_FIX1 | i2/capture/integrate.py:147 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_wire_options` |
| `intfix_suffix` | INT_FIX1 | i2/capture/integrate.py:770 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_committed_suffix` |
| `intfix_target` | INT_FIX1 | i2/capture/integrate.py:145 | engineering_acceptance | `i2.tests.integration.test_capture_bridge.CaptureBridge.test_wire_options` |
| `intfix_terminal` | INT_FIX1 | i2/cursor.py:167 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `intfix_transfer` | INT_FIX1 | i2/replay/link.py:55 | engineering_acceptance | `i2.tests.integration.test_link.Bridge.test_virtual_proxy` |
| `intfix_wire` | INT_FIX1 | i2/capture/integrate.py:531 | engineering_acceptance | `i2.tests.integration.test_join.Integrated.test_wire` |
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
| `w1_s3_definition` | W1 | i2/contracts/inputs.py:265 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_s3_limit` |
| `w1_schedule` | W1 | i2/contracts/inputs.py:300 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_schedule` |
| `w1_shadow` | W1 | i2/contracts/dispatch.py:157 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_sub_and_shadow` |
| `w1_slot` | W1 | i2/schema.py:73 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1_storage` | W1 | i2/contracts/evidence.py:162 | safety_stop | `i2.tests.contract.test_contract.Contract.test_evidence` |
| `w1_supplier` | W1 | i2/contracts/wire.py:321 | endpoint_availability | `i2.tests.contract.test_contract.Contract.test_sub_and_shadow` |
| `w1_tail` | W1 | i2/contracts/inputs.py:240 | treatment_validity | `i2.tests.contract.test_contract.Contract.test_bindings` |
| `w1_versions` | W1 | i2/contracts/codec.py:89 | engineering_acceptance | `i2.tests.contract.test_contract.Contract.test_versions_and_fields` |
| `w1b_cursor_advance` | W1B | i2/cursor.py:172 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_consumed` |
| `w1b_cursor_advance_action` | W1B | i2/cursor.py:172 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_callback` | W1B | i2/cursor.py:294 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_preconditions` |
| `w1b_cursor_cleanup` | W1B | i2/cursor.py:134 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_stops` |
| `w1b_cursor_clock` | W1B | i2/cursor.py:140 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_release_bounds` |
| `w1b_cursor_deviation` | W1B | i2/cursor.py:106 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_consumed` |
| `w1b_cursor_directory` | W1B | i2/cursor.py:282 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_external_pins` |
| `w1b_cursor_durable` | W1B | i2/cursor.py:299 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_crash` |
| `w1b_cursor_entered_setup` | W1B | i2/cursor.py:174 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_entered_withheld` | W1B | i2/cursor.py:174 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_exhaustion` | W1B | i2/cursor.py:151 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_exhaustion` |
| `w1b_cursor_finish_head` | W1B | i2/cursor.py:131 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_retained` |
| `w1b_cursor_flush` | W1B | i2/cursor.py:231 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_journal_sync` |
| `w1b_cursor_global` | W1B | i2/cursor.py:138 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_head` | W1B | i2/cursor.py:289 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_external_pins` |
| `w1b_cursor_hold` | W1B | i2/cursor.py:160 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_stops` |
| `w1b_cursor_lock` | W1B | i2/cursor.py:268 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_serial` |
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
| `w1b_cursor_series` | W1B | i2/cursor.py:273 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_external_pins` |
| `w1b_cursor_settled` | W1B | i2/cursor.py:314 | engineering_acceptance | `i2.tests.plan.test_cursor.CursorTests.test_retained` |
| `w1b_cursor_setup_verdict` | W1B | i2/cursor.py:156 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_setup_worst` | W1B | i2/cursor.py:156 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_progression_scope` |
| `w1b_cursor_slot_match` | W1B | i2/cursor.py:128 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_foreign_attempt` |
| `w1b_cursor_sync` | W1B | i2/cursor.py:232 | safety_stop | `i2.tests.plan.test_cursor.CursorTests.test_journal_sync` |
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
| `w1b_pins_contract_digest` | W1B | i2/pins.py:20 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_fixed` |
| `w1b_pins_exposure` | W1B | i2/pins.py:62 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_fixed` |
| `w1b_pins_fixed` | W1B | i2/pins.py:28 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_fixed` |
| `w1b_pins_inventory` | W1B | i2/pins.py:45 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_reviewed` |
| `w1b_pins_schema_digest` | W1B | i2/pins.py:18 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_fixed` |
| `w1b_pins_verification` | W1B | i2/pins.py:56 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_reviewed` |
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
| `w1b_s3_amendment` | W1B | i2/pins.py:15 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_s3_digests` |
| `w1b_s3_definitions` | W1B | i2/pins.py:19 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_s3_digests` |
| `w1b_s3_master` | W1B | i2/plan.py:260 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_s3_projections` |
| `w1b_s3_projection` | W1B | i2/plan.py:154 | engineering_acceptance | `i2.tests.plan.test_inputs.Pins.test_s3_projections` |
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
| `w2_activation` | W2 | moq-transport/src/i1/dispatch/relay.rs:123 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_add` | W2 | moq-transport/src/i1/dispatch/choice.rs:110 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_admission` | W2 | moq-transport/src/i1/dispatch/output.rs:144 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_admission_release` | W2 | moq-transport/src/i1/dispatch/output.rs:142 | engineering_acceptance | `admission_after_wait_charge_must_resample` |
| `w2_admission_time` | W2 | moq-transport/src/i1/dispatch/output.rs:118 | engineering_acceptance | `admission_after_wait_charge_must_resample` |
| `w2_admit_wake` | W2 | moq-transport/src/i1/dispatch/output.rs:150 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_after_expiry` | W2 | moq-transport/src/i1/dispatch/relay.rs:107 | engineering_acceptance | `expiry_rechecks_commit_and_registration` |
| `w2_age` | W2 | moq-transport/src/i1/dispatch/choice.rs:146 | engineering_acceptance | `dated_recovery_and_startup` |
| `w2_anchor_event` | W2 | moq-transport/src/i1/dispatch/relay.rs:175 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_arm_at_trigger` | W2 | moq-transport/src/i1/dispatch/choice.rs:130 | engineering_acceptance | `relay_waits_to_seal_after_g` |
| `w2_attest` | W2 | moq-transport/src/i1/dispatch/ingress.rs:57 | engineering_acceptance | `inclusive_d_and_once_only_ingress` |
| `w2_b_ticks` | W2 | moq-transport/src/i1/dispatch/ingress.rs:123 | engineering_acceptance | `lifecycle_cancel_and_siblings` |
| `w2_base` | W2 | moq-transport/src/i1/dispatch/choice.rs:83 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_bitmap` | W2 | moq-transport/src/i1/dispatch/reports.rs:100 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_bits` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:47 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_blind` | W2 | moq-transport/src/i1/dispatch/choice.rs:85 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_budget` | W2 | moq-transport/src/i1/dispatch/choice.rs:39 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_cache` | W2 | moq-transport/src/i1/dispatch/choice.rs:158 | engineering_acceptance | `r_trigger_has_uncached_history_even_when_choice_agrees` |
| `w2_cached_l1_action` | W2 | moq-transport/src/i1/dispatch/reports.rs:78 | engineering_acceptance | `r_trigger_has_uncached_history_even_when_choice_agrees` |
| `w2_cancel` | W2 | moq-transport/src/i1/dispatch/relay.rs:316 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_cancel_state` | W2 | moq-transport/src/i1/dispatch/relay.rs:72 | engineering_acceptance | `terminal_cancels_execution_and_late_tick_submission` |
| `w2_cancel_wake` | W2 | moq-transport/src/i1/dispatch/output.rs:105 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_catalogue` | W2 | moq-transport/src/i1/dispatch/relay.rs:140 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_changes` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:67 | engineering_acceptance | `tests::w2_fifo_terminal_progress` |
| `w2_charge` | W2 | moq-transport/src/i1/dispatch/output.rs:27 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_closed_install` | W2 | moq-transport/src/i1/dispatch/relay.rs:285 | engineering_acceptance | `no_install_or_admission_across_d` |
| `w2_conflict` | W2 | moq-transport/src/i1/dispatch/reports.rs:69 | engineering_acceptance | `ordered_wire_and_first_valid` |
| `w2_continuation` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:219 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_controller` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:274 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_coverage` | W2 | moq-transport/src/i1/dispatch/relay.rs:216 | engineering_acceptance | `late_join_shadow_and_unknown` |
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
| `w2_drain` | W2 | moq-transport/src/i1/dispatch/relay.rs:327 | engineering_acceptance | `inclusive_d_and_once_only_ingress` |
| `w2_driver_fault` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:201 | engineering_acceptance | `tests::w2_tick_driver_continues_through_failure` |
| `w2_driver_owners` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:180 | engineering_acceptance | `tests::w2_tick_driver_continues_through_failure` |
| `w2_duplicate` | W2 | moq-transport/src/i1/dispatch/reports.rs:76 | engineering_acceptance | `ordered_wire_and_first_valid` |
| `w2_duplicate_bit` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:52 | engineering_acceptance | `tests::w2_barrier_receiver_requires_both_bits` |
| `w2_durable` | W2 | moq-transport/src/i1/dispatch/ingress.rs:39 | engineering_acceptance | `inclusive_d_and_once_only_ingress` |
| `w2_enqueue` | W2 | moq-transport/src/i1/dispatch/reports.rs:154 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_expiry` | W2 | moq-transport/src/i1/dispatch/relay.rs:80 | engineering_acceptance | `late_join_shadow_and_unknown` |
| `w2_fanout` | W2 | moq-transport/src/i1/dispatch/ingress.rs:29 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_fence` | W2 | moq-transport/src/i1/dispatch/relay.rs:177 | engineering_acceptance | `same_microsecond_fence_and_ties` |
| `w2_fifo` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:60 | engineering_acceptance | `tests::w2_fifo_terminal_progress` |
| `w2_fifo_stop` | W2 | moq-transport/src/i1/dispatch/reports.rs:157 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_first` | W2 | moq-transport/src/i1/policy.rs:51 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_first_ref` | W2 | moq-transport/src/i1/dispatch/reports.rs:75 | engineering_acceptance | `ordered_wire_and_first_valid` |
| `w2_foreign_bit` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:52 | engineering_acceptance | `tests::w2_barrier_receiver_requires_both_bits` |
| `w2_forward` | W2 | moq-transport/src/i1/dispatch/ingress.rs:124 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_full` | W2 | moq-transport/src/i1/dispatch/choice.rs:80 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_full_startup` | W2 | moq-transport/src/i1/dispatch/choice.rs:80 | engineering_acceptance | `full_startup_layers` |
| `w2_future` | W2 | moq-transport/src/i1/dispatch/reports.rs:97 | engineering_acceptance | `missed_refresh_and_future_index` |
| `w2_gate_event` | W2 | moq-transport/src/i1/dispatch/relay.rs:267 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_halo` | W2 | moq-transport/src/i1/policy.rs:43 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_hash` | W2 | moq-transport/src/i1/dispatch/reports.rs:105 | engineering_acceptance | `tail_and_immutable_history` |
| `w2_hold` | W2 | moq-transport/src/i1/dispatch/choice.rs:139 | engineering_acceptance | `holds_are_raw_and_survive_missed_refresh` |
| `w2_hold_call` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:130 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_hold_cut` | W2 | moq-transport/src/i1/dispatch/choice.rs:161 | engineering_acceptance | `holds_are_raw_and_survive_missed_refresh` |
| `w2_identity` | W2 | moq-transport/src/i1/dispatch/output.rs:72 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_ids` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:35 | engineering_acceptance | `tests::w2_topology` |
| `w2_inclusive` | W2 | moq-transport/src/i1/dispatch/reports.rs:98 | engineering_acceptance | `same_microsecond_fence_and_ties` |
| `w2_install` | W2 | moq-transport/src/i1/dispatch/relay.rs:291 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_install_return` | W2 | moq-transport/src/i1/dispatch/relay.rs:286 | engineering_acceptance | `no_install_or_admission_across_d` |
| `w2_join_event` | W2 | moq-transport/src/i1/dispatch/relay.rs:70 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_l30` | W2 | moq-transport/src/i1/dispatch/mod.rs:79 | engineering_acceptance | `holds_are_raw_and_survive_missed_refresh` |
| `w2_l6` | W2 | moq-transport/src/i1/dispatch/mod.rs:79 | engineering_acceptance | `holds_are_raw_and_survive_missed_refresh` |
| `w2_lag` | W2 | moq-transport/src/i1/dispatch/choice.rs:150 | engineering_acceptance | `dated_recovery_and_startup` |
| `w2_last_fresh` | W2 | moq-transport/src/i1/dispatch/reports.rs:97 | engineering_acceptance | `tail_and_immutable_history` |
| `w2_late_commit` | W2 | moq-transport/src/i1/dispatch/reports.rs:77 | engineering_acceptance | `local_twelve_relay_eleven_on_the_same_reports` |
| `w2_late_decision` | W2 | moq-transport/src/i1/dispatch/relay.rs:151 | engineering_acceptance | `late_join_shadow_and_unknown` |
| `w2_leases` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:31 | engineering_acceptance | `tests::w2_topology` |
| `w2_length` | W2 | moq-transport/src/i1/dispatch/mod.rs:130 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_limit` | W2 | moq-transport/src/i1/dispatch/mod.rs:143 | engineering_acceptance | `tests::w2_topology` |
| `w2_live_conflict` | W2 | moq-transport/src/i1/dispatch/reports.rs:55 | engineering_acceptance | `live_sequence_faults_preserve_first_identity` |
| `w2_live_duplicate` | W2 | moq-transport/src/i1/dispatch/relay.rs:231 | engineering_acceptance | `live_sequence_faults_preserve_first_identity` |
| `w2_live_first` | W2 | moq-transport/src/i1/dispatch/reports.rs:52 | engineering_acceptance | `live_sequence_faults_preserve_first_identity` |
| `w2_local_commit` | W2 | moq-transport/src/i1/dispatch/reports.rs:161 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_local_insert_time` | W2 | moq-transport/src/i1/dispatch/reports.rs:161 | engineering_acceptance | `local_commit_at_fifo_before_sample_record` |
| `w2_meter` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:59 | engineering_acceptance | `tests::w2_fifo_terminal_progress` |
| `w2_namespace` | W2 | moq-transport/src/i1/wire.rs:127 | engineering_acceptance | `tests::w2_topology` |
| `w2_no_vacant` | W2 | moq-transport/src/i1/dispatch/choice.rs:100 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_partial_only` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:47 | engineering_acceptance | `tests::w2_barrier_receiver_requires_both_bits` |
| `w2_physical_tick` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:118 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_picture` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:127 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_points` | W2 | moq-transport/src/i1/dispatch/mod.rs:131 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_positive` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:35 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_post_anchor` | W2 | moq-transport/src/i1/dispatch/reports.rs:89 | engineering_acceptance | `relay_waits_to_seal_after_g` |
| `w2_pressure` | W2 | moq-transport/src/i1/dispatch/mod.rs:121 | engineering_acceptance | `tests::w2_topology` |
| `w2_pressure_owner` | W2 | moq-transport/src/i1/dispatch/relay.rs:26 | engineering_acceptance | `pressure_has_only_ordered_history` |
| `w2_public_after_a` | W2 | moq-transport/src/i1/dispatch/relay.rs:142 | engineering_acceptance | `public_after_anchor_inclusive_and_next_binding` |
| `w2_public_arm` | W2 | moq-transport/src/i1/dispatch/choice.rs:133 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_queue` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:203 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_range` | W2 | moq-transport/src/i1/dispatch/output.rs:115 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_rank` | W2 | moq-transport/src/i1/dispatch/choice.rs:32 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_raw` | W2 | moq-transport/src/i1/dispatch/output.rs:36 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_recovery` | W2 | moq-transport/src/i1/dispatch/choice.rs:150 | engineering_acceptance | `dated_recovery_and_startup` |
| `w2_reject` | W2 | moq-transport/src/i1/dispatch/reports.rs:36 | engineering_acceptance | `ordered_wire_and_first_valid` |
| `w2_reject_points` | W2 | moq-transport/src/i1/dispatch/mod.rs:123 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_release` | W2 | moq-transport/src/i1/dispatch/output.rs:105 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_repeat_expiry` | W2 | moq-transport/src/i1/dispatch/relay.rs:105 | engineering_acceptance | `expiry_rechecks_commit_and_registration` |
| `w2_report_commit` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:152 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_report_loop` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:79 | engineering_acceptance | `tests::w2_fifo_terminal_progress` |
| `w2_reuse_prior_l1` | W2 | moq-transport/src/i1/dispatch/choice.rs:163 | engineering_acceptance | `equal_dated_layers_still_require_a_new_call` |
| `w2_role_seal` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:218 | engineering_acceptance | `tests::w2_driver_seals_outside_owner` |
| `w2_route` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:38 | engineering_acceptance | `tests::w2_topology` |
| `w2_sample` | W2 | moq-transport/src/i1/dispatch/reports.rs:152 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_scheduled_a1` | W2 | moq-transport/src/i1/dispatch/relay.rs:134 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_scope` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:12 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_selection` | W2 | moq-transport/src/i1/dispatch/relay.rs:14 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_send_failed` | W2 | moq-transport/src/i1/dispatch/reports.rs:125 | engineering_acceptance | `local_twelve_relay_eleven_on_the_same_reports` |
| `w2_setup` | W2 | moq-transport/src/i1/dispatch/mod.rs:148 | engineering_acceptance | `tests::w2_topology` |
| `w2_shadow` | W2 | moq-transport/src/i1/dispatch/relay.rs:217 | engineering_acceptance | `late_join_shadow_and_unknown` |
| `w2_shadow_final` | W2 | moq-transport/src/i1/dispatch/relay.rs:180 | engineering_acceptance | `shadow_is_final_before_late_anchor` |
| `w2_signal` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:61 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_site` | W2 | moq-transport/src/i1/dispatch/choice.rs:135 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_skip` | W2 | moq-transport/src/i1/dispatch/choice.rs:39 | engineering_acceptance | `selection_edges_and_current_row` |
| `w2_sort` | W2 | moq-transport/src/i1/dispatch/reports.rs:94 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_sorted` | W2 | moq-transport/src/i1/dispatch/reports.rs:88 | engineering_acceptance | `tail_and_immutable_history` |
| `w2_split` | W2 | moq-transport/src/i1/fanout.rs:484 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_startup` | W2 | moq-transport/src/i1/dispatch/choice.rs:144 | engineering_acceptance | `dated_recovery_and_startup` |
| `w2_strict` | W2 | moq-transport/src/i1/dispatch/reports.rs:97 | engineering_acceptance | `same_microsecond_fence_and_ties` |
| `w2_strict_f` | W2 | moq-transport/src/i1/dispatch/relay.rs:198 | engineering_acceptance | `relay_waits_to_seal_after_g` |
| `w2_tail` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:60 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_terminal` | W2 | moq-transport/src/i1/dispatch/reports.rs:142 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_tick_contention` | W2 | moq-transport/src/i1/dispatch/ingress.rs:130 | engineering_acceptance | `contended_owner_and_writer_fault_do_not_stop_fast_ticks` |
| `w2_tick_deadline` | W2 | moq-transport/src/i1/dispatch/ingress.rs:123 | engineering_acceptance | `terminal_cancels_execution_and_late_tick_submission` |
| `w2_tick_deferred` | W2 | moq-transport/src/i1/dispatch/ingress.rs:96 | engineering_acceptance | `contended_owner_and_writer_fault_do_not_stop_fast_ticks` |
| `w2_tick_event` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:117 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_tick_fault` | W2 | moq-transport/src/i1/dispatch/ingress.rs:124 | engineering_acceptance | `contended_owner_and_writer_fault_do_not_stop_fast_ticks` |
| `w2_tick_hash` | W2 | moq-transport/src/i1/dispatch/ingress.rs:129 | engineering_acceptance | `tick_before_policy_and_visual_work` |
| `w2_tick_live` | W2 | moq-transport/src/i1/dispatch/relay.rs:303 | engineering_acceptance | `terminal_cancels_execution_and_late_tick_submission` |
| `w2_tick_registration` | W2 | moq-transport/src/i1/dispatch/ingress.rs:129 | engineering_acceptance | `tick_before_policy_and_visual_work` |
| `w2_ticks` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:109 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w2_tie_order` | W2 | moq-transport/src/i1/dispatch/relay.rs:277 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_timers` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:237 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_tracks` | W2 | moq-transport/src/i1/fanout.rs:43 | engineering_acceptance | `tests::w2_topology` |
| `w2_trigger` | W2 | moq-transport/src/i1/dispatch/relay.rs:206 | engineering_acceptance | `all_triggers_and_physical_paths` |
| `w2_uncached_members` | W2 | moq-transport/src/i1/dispatch/choice.rs:169 | engineering_acceptance | `actual_selector_call_is_bound_to_anchor` |
| `w2_unreachable` | W2 | moq-transport/src/i1/dispatch/choice.rs:24 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_unsealed_r` | W2 | moq-transport/src/i1/dispatch/relay.rs:204 | engineering_acceptance | `relay_waits_to_seal_after_g` |
| `w2_v1` | W2 | moq-transport/src/i1/dispatch/relay.rs:333 | engineering_acceptance | `lifecycle_cancel_and_siblings` |
| `w2_v1_action` | W2 | moq-transport/src/i1/dispatch/relay.rs:337 | engineering_acceptance | `lifecycle_cancel_and_siblings` |
| `w2_v1_barrier` | W2 | moq-transport/src/i1/dispatch/relay.rs:335 | engineering_acceptance | `lifecycle_cancel_and_siblings` |
| `w2_vacant` | W2 | moq-transport/src/i1/dispatch/choice.rs:100 | engineering_acceptance | `fifo_commit_and_retained_names` |
| `w2_validation` | W2 | moq-transport/src/i1/dispatch/ingress.rs:44 | engineering_acceptance | `malformed_and_ordered_cancel` |
| `w2_wait_release` | W2 | moq-transport/src/i1/dispatch/output.rs:91 | engineering_acceptance | `pre_anchor_capacity_and_release` |
| `w2_waiting` | W2 | moq-transport/src/i1/dispatch/output.rs:134 | engineering_acceptance | `pre_anchor_capacity_and_release` |
| `w2_withdraw` | W2 | moq-transport/src/i1/dispatch/relay.rs:297 | engineering_acceptance | `sub_public_latch_and_reentry` |
| `w2_worker_finish` | W2 | skew-moq-spike/src/bin/i1_role/controller/mod.rs:211 | engineering_acceptance | `tests::w2_relay_ports` |
| `w2_wrong_key` | W2 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:31 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w3_abandon` | W3 | moq-transport/src/session/wiring/sub/relay.rs:174 | engineering_acceptance | `session::wiring::sub::tests::admission_edges` |
| `w3_accounting` | W3 | moq-transport/src/session/wiring/sub/relay.rs:381 | engineering_acceptance | `session::wiring::sub::tests::accounting_race` |
| `w3_activate` | W3 | moq-transport/src/session/wiring/sub/relay.rs:309 | engineering_acceptance | `session::wiring::sub::tests::ordering_and_duplicates` |
| `w3_alias` | W3 | moq-transport/src/session/wiring/sub/mod.rs:154 | engineering_acceptance | `session::wiring::sub::tests::negotiated_limits` |
| `w3_attestation_clock` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:210 | engineering_acceptance | `session::wiring::sub::tests::native_receipt_clock` |
| `w3_available` | W3 | moq-transport/src/session/wiring/sub/relay.rs:215 | engineering_acceptance | `session::wiring::sub::tests::negative_reentry` |
| `w3_barrier_scope` | W3 | moq-transport/src/session/wiring/sub/barrier.rs:57 | engineering_acceptance | `session::wiring::sub::tests::lifecycle_barriers` |
| `w3_body` | W3 | moq-transport/src/session/wiring/sub/relay.rs:264 | engineering_acceptance | `session::wiring::sub::tests::negative_reentry` |
| `w3_callback` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:240 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_cancel` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:79 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_cancel_v1` | W3 | moq-transport/src/session/wiring/sub/barrier.rs:65 | engineering_acceptance | `session::wiring::sub::tests::lifecycle_barriers` |
| `w3_claim` | W3 | moq-transport/src/session/wiring/sub/relay.rs:362 | engineering_acceptance | `session::wiring::sub::tests::withdrawal_before_claim` |
| `w3_control` | W3 | moq-transport/src/session/wiring.rs:268 | engineering_acceptance | `session::wiring::sub::tests::maximum_churn` |
| `w3_control_add` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:100 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_admit_time` | W3 | moq-transport/src/session/wiring/sub/relay.rs:129 | engineering_acceptance | `session::wiring::sub::tests::last_prerequisite_clock` |
| `w3_control_allocate` | W3 | moq-transport/src/session/request_id.rs:153 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_decode` | W3 | moq-transport/src/session/mod.rs:980 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_dequeue` | W3 | moq-transport/src/session/wiring/sub/mod.rs:144 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_enqueued` | W3 | moq-transport/src/session/request_id.rs:142 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_fifo` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:238 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_id` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:93 | engineering_acceptance | `session::wiring::sub::tests::maximum_churn` |
| `w3_control_notified` | W3 | moq-transport/src/session/publisher.rs:976 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_remove` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:82 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_sent` | W3 | moq-transport/src/session/mod.rs:942 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_control_stamp` | W3 | moq-transport/src/session/wiring.rs:256 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_cross` | W3 | moq-transport/src/session/wiring/sub/relay.rs:348 | engineering_acceptance | `session::wiring::output::sub_cancel_poll_orders` |
| `w3_done_conflict` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:164 | engineering_acceptance | `session::wiring::sub::tests::retired_count` |
| `w3_done_count` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:120 | engineering_acceptance | `session::wiring::sub::tests::retired_count` |
| `w3_done_first` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:152 | engineering_acceptance | `session::wiring::sub::tests::retired_count` |
| `w3_done_retired` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:143 | engineering_acceptance | `session::wiring::sub::tests::delayed_controls` |
| `w3_drain` | W3 | moq-transport/src/session/wiring/sub/relay.rs:130 | engineering_acceptance | `session::wiring::sub::tests::admission_edges` |
| `w3_dupe` | W3 | moq-transport/src/session/wiring.rs:161 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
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
| `w3_idcap` | W3 | moq-transport/src/session/wiring.rs:313 | engineering_acceptance | `session::wiring::sub::tests::identity_and_task_limits` |
| `w3_incarnation` | W3 | moq-transport/src/session/wiring.rs:316 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_install` | W3 | moq-transport/src/session/wiring/sub/relay.rs:225 | engineering_acceptance | `session::wiring::sub::tests::negative_reentry` |
| `w3_install_clock` | W3 | moq-transport/src/session/wiring/sub/relay.rs:225 | engineering_acceptance | `session::wiring::sub::tests::last_prerequisite_clock` |
| `w3_join` | W3 | moq-transport/src/session/wiring/sub/relay.rs:304 | engineering_acceptance | `session::wiring::sub::tests::admission_edges` |
| `w3_join_once` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:127 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_join_row` | W3 | moq-transport/src/session/wiring.rs:742 | engineering_acceptance | `session::wiring::sub::tests::supervisor_lifetime` |
| `w3_largest` | W3 | moq-transport/src/session/wiring/sub/relay.rs:200 | engineering_acceptance | `session::wiring::sub::tests::negative_reentry` |
| `w3_latch_clock` | W3 | moq-transport/src/session/wiring/sub/relay.rs:309 | engineering_acceptance | `session::wiring::sub::tests::last_prerequisite_clock` |
| `w3_limits` | W3 | moq-transport/src/session/request_id.rs:85 | engineering_acceptance | `session::wiring::sub::tests::negotiated_limits` |
| `w3_namespace` | W3 | moq-transport/src/session/wiring/sub/setup.rs:54 | engineering_acceptance | `session::wiring::sub::tests::four_session_setup` |
| `w3_ordered` | W3 | moq-transport/src/session/wiring/sub/mod.rs:95 | engineering_acceptance | `session::wiring::sub::tests::ordered_snapshot` |
| `w3_partial` | W3 | moq-transport/src/session/subscriber.rs:1494 | engineering_acceptance | `session::wiring::sub::tests::lifecycle_barriers` |
| `w3_pending` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:86 | engineering_acceptance | `session::wiring::sub::tests::vacancy_and_retry` |
| `w3_permission` | W3 | moq-transport/src/session/wiring/sub/relay.rs:97 | engineering_acceptance | `session::wiring::output::sub_cancel_poll_orders` |
| `w3_physical` | W3 | moq-transport/src/session/wiring/sub/setup.rs:53 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_poll` | W3 | moq-transport/src/session/wiring/output.rs:152 | engineering_acceptance | `session::wiring::output::sub_cancel_poll_orders` |
| `w3_poll_span` | W3 | moq-transport/src/session/wiring/output.rs:154 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_port` | W3 | moq-transport/src/session/wiring/sub/mod.rs:214 | engineering_acceptance | `session::wiring::sub::tests::ordered_snapshot` |
| `w3_prebind` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:67 | engineering_acceptance | `session::wiring::sub::tests::maximum_churn` |
| `w3_prefix` | W3 | moq-transport/src/session/wiring/output.rs:351 | engineering_acceptance | `session::wiring::sub::tests::lifecycle_barriers` |
| `w3_priority` | W3 | moq-transport/src/session/wiring/sub/mod.rs:34 | engineering_acceptance | `session::wiring::sub::tests::maximum_churn` |
| `w3_profile` | W3 | moq-transport/src/session/wiring/sub/mod.rs:116 | engineering_acceptance | `session::wiring::sub::tests::negotiated_limits` |
| `w3_publication` | W3 | moq-transport/src/session/wiring/sub/relay.rs:283 | engineering_acceptance | `session::wiring::sub::tests::admission_edges` |
| `w3_pump` | W3 | moq-transport/src/session/wiring/sub/relay.rs:439 | engineering_acceptance | `session::wiring::sub::tests::pump_retains_integrity` |
| `w3_range` | W3 | moq-transport/src/session/wiring/sub/relay.rs:120 | engineering_acceptance | `session::wiring::sub::tests::frozen_watermark` |
| `w3_raw_reset` | W3 | moq-transport/src/session/wiring/sub/input.rs:69 | engineering_acceptance | `session::wiring::sub::tests::native_reset_boundary` |
| `w3_readback` | W3 | moq-transport/src/session/wiring/sub/setup.rs:111 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_reader` | W3 | moq-transport/src/session/subscriber.rs:1204 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_reader_refusal` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:159 | engineering_acceptance | `session::wiring::sub::tests::refusal_race` |
| `w3_receipt` | W3 | moq-transport/src/session/wiring/sub/input.rs:35 | engineering_acceptance | `session::wiring::sub::tests::native_receipt_clock` |
| `w3_refresh` | W3 | moq-transport/src/session/wiring/sub/relay.rs:273 | engineering_acceptance | `session::wiring::sub::tests::frozen_watermark` |
| `w3_refuse_register` | W3 | moq-transport/src/session/wiring.rs:62 | engineering_acceptance | `session::wiring::sub::tests::refusal_race` |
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
| `w3_reset_scope` | W3 | moq-transport/src/session/wiring/sub/mod.rs:297 | engineering_acceptance | `session::wiring::sub::tests::native_reset_boundary` |
| `w3_response` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:198 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_retention` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:37 | engineering_acceptance | `session::wiring::sub::tests::vacancy_and_retry` |
| `w3_retire` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:110 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_retry` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:169 | engineering_acceptance | `session::wiring::sub::tests::vacancy_and_retry` |
| `w3_revoke_bit` | W3 | moq-transport/src/session/wiring/sub/relay.rs:409 | engineering_acceptance | `session::wiring::sub::tests::revoke_order` |
| `w3_revoke_gate` | W3 | moq-transport/src/session/wiring.rs:188 | engineering_acceptance | `session::wiring::sub::tests::revoke_order` |
| `w3_revoke_sequence` | W3 | moq-transport/src/session/wiring/sub/relay.rs:423 | engineering_acceptance | `session::wiring::sub::tests::revoke_order` |
| `w3_revoke_wake` | W3 | moq-transport/src/session/wiring/sub/relay.rs:176 | engineering_acceptance | `session::wiring::sub::tests::revoke_order` |
| `w3_rollback` | W3 | moq-transport/src/session/wiring/sub/relay.rs:142 | engineering_acceptance | `session::wiring::sub::relay::rejected_offer` |
| `w3_s3_i1` | W3 | moq-transport/src/session/wiring/sub/mod.rs:261 | engineering_acceptance | `session::wiring::sub::tests::endpoint_control_pools` |
| `w3_s3_port` | W3 | moq-transport/src/session/wiring/sub/mod.rs:260 | engineering_acceptance | `session::wiring::sub::tests::endpoint_control_pools` |
| `w3_s3_serial` | W3 | moq-transport/src/session/wiring/sub/mod.rs:262 | engineering_acceptance | `session::wiring::sub::tests::endpoint_control_pools` |
| `w3_scope` | W3 | moq-transport/src/session/wiring/sub/relay.rs:388 | engineering_acceptance | `session::wiring::sub::tests::stopped_writer_sibling` |
| `w3_sequence` | W3 | moq-transport/src/session/wiring/sub/mod.rs:97 | engineering_acceptance | `session::wiring::sub::tests::ordering_and_duplicates` |
| `w3_setup_after` | W3 | moq-transport/src/session/wiring.rs:242 | engineering_acceptance | `session::wiring::sub::tests::binding_loss` |
| `w3_setup_loss` | W3 | moq-transport/src/session/wiring.rs:248 | engineering_acceptance | `session::wiring::sub::tests::binding_loss` |
| `w3_setup_stage` | W3 | moq-transport/src/session/wiring/sub/setup.rs:48 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_setup_visual` | W3 | moq-transport/src/session/wiring.rs:243 | engineering_acceptance | `session::wiring::sub::tests::binding_loss` |
| `w3_snapshot` | W3 | moq-transport/src/session/wiring/sub/relay.rs:202 | engineering_acceptance | `session::wiring::sub::tests::frozen_watermark` |
| `w3_startup` | W3 | moq-transport/src/session/wiring.rs:676 | engineering_acceptance | `session::wiring::sub::tests::supervisor_lifetime` |
| `w3_stop_code` | W3 | moq-transport/src/session/wiring/output.rs:230 | engineering_acceptance | `session::wiring::sub::tests::stopped_writer_sibling` |
| `w3_strict_g` | W3 | moq-transport/src/session/wiring/sub/relay.rs:299 | engineering_acceptance | `session::wiring::sub::tests::admission_edges` |
| `w3_sub_route` | W3 | moq-transport/src/session/mod.rs:1032 | engineering_acceptance | `session::wiring::sub::tests::wire_session` |
| `w3_target` | W3 | moq-transport/src/session/wiring/sub/mod.rs:37 | engineering_acceptance | `session::wiring::sub::tests::negative_reentry` |
| `w3_task_inline` | W3 | moq-transport/src/session/wiring.rs:683 | engineering_acceptance | `session::wiring::sub::tests::supervisor_lifetime` |
| `w3_task_join` | W3 | moq-transport/src/session/wiring.rs:748 | engineering_acceptance | `session::wiring::sub::tests::supervisor_lifetime` |
| `w3_tasks` | W3 | moq-transport/src/session/wiring/sub/mod.rs:236 | engineering_acceptance | `session::wiring::sub::tests::identity_and_task_limits` |
| `w3_terminal` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:169 | engineering_acceptance | `session::wiring::sub::tests::late_binding` |
| `w3_terminal_cross` | W3 | moq-transport/src/session/wiring/output.rs:80 | engineering_acceptance | `session::wiring::output::terminal_source_clock` |
| `w3_terminal_span` | W3 | moq-transport/src/session/wiring/output.rs:81 | engineering_acceptance | `session::wiring::output::terminal_source_clock` |
| `w3_tick_reset` | W3 | moq-transport/src/session/wiring/sub/mod.rs:298 | engineering_acceptance | `session::wiring::sub::tests::native_reset_boundary` |
| `w3_turn` | W3 | moq-transport/src/session/wiring/sub/viewer.rs:63 | engineering_acceptance | `session::wiring::sub::tests::vacancy_and_retry` |
| `w3_uni` | W3 | moq-transport/src/session/wiring/sub/mod.rs:259 | engineering_acceptance | `session::wiring::sub::tests::identity_and_task_limits` |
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
| `w4_accept_quiescence` | W4 | moq-transport/src/session/wiring/meter.rs:497 | engineering_acceptance | `session::wiring::meter::w4::raw` |
| `w4_accept_required` | W4 | moq-transport/src/session/wiring/meter.rs:519 | engineering_acceptance | `session::wiring::meter::w4::raw` |
| `w4_accept_result` | W4 | moq-transport/src/session/wiring/meter.rs:494 | engineering_acceptance | `session::wiring::meter::w4::raw` |
| `w4_accept_stop` | W4 | moq-transport/src/session/wiring/meter.rs:481 | engineering_acceptance | `session::wiring::meter::w4::raw` |
| `w4_activate` | W4 | skew-moq-spike/src/bin/i1_role/network.rs:25 | engineering_acceptance | `network::w4_activation` |
| `w4_activate_meter` | W4 | moq-transport/src/session/wiring/meter.rs:455 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_aggregate` | W4 | moq-transport/src/i1/record.rs:84 | safety_stop | `i1::record::w4_aggregate_and_burst` |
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
| `w4_extend` | W4 | moq-transport/src/i1/record.rs:235 | engineering_acceptance | `i1::record::w4_extension` |
| `w4_extend_limit` | W4 | moq-transport/src/i1/record.rs:234 | engineering_acceptance | `i1::record::w4_extension` |
| `w4_freeze_first` | W4 | i2/capture/storage.py:345 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_score_set` |
| `w4_freeze_link` | W4 | i2/capture/storage.py:379 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_score_set` |
| `w4_freeze_raw` | W4 | i2/capture/storage.py:349 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_correction` |
| `w4_freeze_set` | W4 | i2/capture/storage.py:347 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_correction` |
| `w4_guard_cpu` | W4 | i2/capture/safety.py:24 | safety_stop | `i2.tests.capture.test_capture.Capture.test_process` |
| `w4_guard_roster` | W4 | i2/capture/safety.py:32 | safety_stop | `i2.tests.capture.test_capture.Capture.test_process` |
| `w4_guard_rss` | W4 | i2/capture/safety.py:25 | safety_stop | `i2.tests.capture.test_capture.Capture.test_process` |
| `w4_loss_stop` | W4 | moq-transport/src/i1/record.rs:61 | engineering_acceptance | `i1::record::w4_reservation` |
| `w4_meter_branches` | W4 | moq-transport/src/session/wiring/meter.rs:270 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_meter_counters` | W4 | moq-transport/src/session/wiring/meter.rs:297 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_meter_pending` | W4 | moq-transport/src/session/wiring/meter.rs:286 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_meter_sequence` | W4 | moq-transport/src/session/wiring/meter.rs:273 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_meter_stats` | W4 | moq-transport/src/session/wiring/meter.rs:299 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_meter_writer` | W4 | moq-transport/src/session/wiring/meter.rs:310 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w4_monitor_epoch` | W4 | moq-transport/src/session/wiring/meter.rs:344 | engineering_acceptance | `session::wiring::meter::w4::shutdown` |
| `w4_monitor_final` | W4 | moq-transport/src/session/wiring/meter.rs:369 | engineering_acceptance | `session::wiring::meter::w4::shutdown` |
| `w4_monitor_lifetime` | W4 | moq-transport/src/session/wiring/meter.rs:362 | engineering_acceptance | `session::wiring::meter::w4::shutdown` |
| `w4_monitor_proof` | W4 | i2/capture/native.py:279 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_shutdown_grid` |
| `w4_monitor_skip` | W4 | moq-transport/src/session/wiring/meter.rs:364 | engineering_acceptance | `session::wiring::meter::w4::shutdown` |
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
| `w4_pack` | W4 | moq-transport/src/i1/record.rs:457 | engineering_acceptance | `i1::record::w4_aggregate_and_burst` |
| `w4_poll_cursor` | W4 | i2/capture/transport.py:277 | treatment_validity | `i2.tests.capture.test_capture.Capture.test_identity_and_cursor` |
| `w4_polls` | W4 | i2/capture/transport.py:278 | treatment_validity | `i2.tests.capture.test_capture.Capture.test_identity_and_cursor` |
| `w4_quinn_ack` | W4 | i2/capture/quinn.py:118 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_append` | W4 | i2/capture/quinn.py:125 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_disposal` | W4 | i2/capture/quinn.py:51 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_double` | W4 | i2/capture/quinn.py:156 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_enable` | W4 | i2/capture/quinn.py:29 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_fin` | W4 | i2/capture/quinn.py:113 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_initial_rx` | W4 | i2/capture/quinn.py:172 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_length` | W4 | i2/capture/quinn.py:156 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_observer` | W4 | i2/capture/quinn.py:63 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_order` | W4 | i2/capture/quinn.py:101 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_overflow` | W4 | i2/capture/quinn.py:54 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_reset` | W4 | i2/capture/quinn.py:128 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_retry` | W4 | i2/capture/quinn.py:116 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_rx_tail` | W4 | i2/capture/quinn.py:162 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_send` | W4 | i2/capture/quinn.py:113 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_tag` | W4 | i2/capture/quinn.py:156 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_tx_tail` | W4 | i2/capture/quinn.py:163 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_quinn_wire_length` | W4 | i2/capture/quinn.py:171 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w4_raw_cursor` | W4 | moq-transport/src/session/wiring/meter.rs:504 | endpoint_availability | `session::wiring::meter::w4::raw` |
| `w4_raw_end` | W4 | moq-transport/src/session/wiring/meter.rs:519 | endpoint_availability | `session::wiring::meter::w4::raw` |
| `w4_read_return` | W4 | moq-transport/src/session/reader.rs:118 | endpoint_availability | `session::reader::w4_read_return` |
| `w4_receiver_absence` | W4 | i2/capture/receiver.py:311 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_absence` |
| `w4_receiver_alias` | W4 | i2/capture/receiver.py:194 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_receiver_arm` | W4 | i2/capture/receiver.py:310 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_absence` |
| `w4_receiver_clock` | W4 | i2/capture/receiver.py:290 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_absence` |
| `w4_receiver_cursor` | W4 | i2/capture/receiver.py:203 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_receiver_horizon` | W4 | i2/capture/receiver.py:317 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_horizons` |
| `w4_receiver_inventory` | W4 | i2/capture/receiver.py:215 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_receiver_io_order` | W4 | i2/capture/receiver.py:187 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_receiver_pre_alias` | W4 | i2/capture/receiver.py:265 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_receiver_raw` | W4 | i2/capture/receiver.py:91 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_horizons` |
| `w4_receiver_receipt` | W4 | i2/capture/receiver.py:272 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_receiver_seal` | W4 | i2/capture/receiver.py:126 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_loss_terminal` |
| `w4_receiver_terminal` | W4 | i2/capture/receiver.py:292 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_absence` |
| `w4_receiver_validation` | W4 | i2/capture/receiver.py:288 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_report_alias` | W4 | moq-transport/src/session/wiring/meter.rs:139 | treatment_validity | `session::wiring::meter::w4::reporter` |
| `w4_report_request` | W4 | moq-transport/src/session/wiring/meter.rs:465 | treatment_validity | `session::wiring::meter::w4::reporter` |
| `w4_reservation` | W4 | moq-transport/src/i1/record.rs:81 | engineering_acceptance | `i1::record::w4_reservation` |
| `w4_reservation_min` | W4 | moq-transport/src/i1/record.rs:168 | engineering_acceptance | `i1::record::w4_reservation` |
| `w4_reservation_required` | W4 | moq-transport/src/i1/record.rs:162 | engineering_acceptance | `i1::record::w4_reservation` |
| `w4_retain_prior` | W4 | i2/capture/storage.py:341 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_correction` |
| `w4_rx_admission_stop` | W4 | i2/capture/receiver.py:370 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_attempts` | W4 | i2/capture/receiver.py:377 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_audit_period` | W4 | i2/capture/receiver.py:112 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_binding` | W4 | i2/capture/receiver.py:286 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_identity_and_cursor` |
| `w4_rx_child` | W4 | i2/capture/receiver.py:362 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_digest` | W4 | i2/capture/receiver.py:285 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_attestation` |
| `w4_rx_endpoint` | W4 | i2/capture/receiver.py:112 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_exit` | W4 | i2/capture/receiver.py:372 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_frame` | W4 | i2/capture/receiver.py:245 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_key` | W4 | i2/capture/receiver.py:310 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_native_stamp` | W4 | i2/capture/receiver.py:169 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_attestation` |
| `w4_rx_native_through` | W4 | i2/capture/receiver.py:395 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_partial` | W4 | i2/capture/receiver.py:265 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_partition` | W4 | i2/capture/receiver.py:229 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_positive_clock` | W4 | i2/capture/receiver.py:286 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_identity_and_cursor` |
| `w4_rx_prefix` | W4 | i2/capture/receiver.py:235 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_rx_ref` | W4 | i2/capture/receiver.py:173 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_attestation` |
| `w4_rx_result` | W4 | i2/capture/receiver.py:72 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_attestation` |
| `w4_rx_result_native` | W4 | i2/capture/receiver.py:347 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_span_result` | W4 | i2/capture/receiver.py:380 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_raw_boundary` |
| `w4_rx_stop_cause` | W4 | i2/capture/receiver.py:107 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_receiver_integrity` |
| `w4_rx_stop_gap` | W4 | i2/capture/receiver.py:295 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_stream_end` | W4 | i2/capture/receiver.py:378 | endpoint_availability | `i2.tests.capture.test_capture.Capture.test_native_ingress` |
| `w4_rx_track` | W4 | i2/capture/receiver.py:118 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partition` |
| `w4_s3_audit` | W4 | i2/capture/integrate.py:1244 | engineering_acceptance | `i2.tests.capture.test_control_peak.ControlPeak.test_native_limit` |
| `w4_s3_carry` | W4 | i2/capture/control_peak.py:61 | engineering_acceptance | `i2.tests.capture.test_control_peak.ControlPeak.test_threshold` |
| `w4_s3_count` | W4 | i2/capture/control_peak.py:92 | engineering_acceptance | `i2.tests.capture.test_control_peak.ControlPeak.test_unknown` |
| `w4_s3_dwell` | W4 | i2/capture/control_peak.py:56 | engineering_acceptance | `i2.tests.capture.test_control_peak.ControlPeak.test_threshold` |
| `w4_s3_frees` | W4 | i2/capture/burst.py:84 | engineering_acceptance | `i2.tests.integration.test_recorder.Recorder.test_bounds` |
| `w4_s3_owner` | W4 | i2/capture/control_peak.py:186 | engineering_acceptance | `i2.tests.capture.test_control_peak.ControlPeak.test_failure_evidence` |
| `w4_s3_peak` | W4 | i2/capture/control_peak.py:95 | engineering_acceptance | `i2.tests.capture.test_control_peak.ControlPeak.test_threshold` |
| `w4_s3_pool` | W4 | i2/capture/storage.py:413 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_churn` |
| `w4_s3_seal` | W4 | i2/capture/control_peak.py:192 | engineering_acceptance | `i2.tests.capture.test_control_peak.ControlPeak.test_failure_evidence` |
| `w4_s3_serial` | W4 | i2/capture/control_peak.py:69 | engineering_acceptance | `i2.tests.capture.test_control_peak.ControlPeak.test_bad_order` |
| `w4_s3_threshold` | W4 | i2/capture/control_peak.py:151 | engineering_acceptance | `i2.tests.capture.test_control_peak.ControlPeak.test_threshold` |
| `w4_safety_end` | W4 | i2/capture/safety.py:109 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reap` |
| `w4_safety_exit` | W4 | i2/capture/safety.py:74 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reap` |
| `w4_safety_generation` | W4 | i2/capture/safety.py:113 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reap` |
| `w4_safety_grid` | W4 | i2/capture/safety.py:90 | safety_stop | `i2.tests.capture.test_capture.Capture.test_safety` |
| `w4_safety_high_water` | W4 | i2/capture/safety.py:59 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_guard_start` |
| `w4_safety_hwm` | W4 | i2/capture/safety.py:82 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reap` |
| `w4_safety_independent` | W4 | i2/capture/safety.py:154 | safety_stop | `i2.tests.capture.test_capture.Capture.test_guard` |
| `w4_safety_late` | W4 | i2/capture/safety.py:130 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_guard_start` |
| `w4_safety_output` | W4 | i2/capture/safety.py:64 | safety_stop | `i2.tests.capture.test_capture.Capture.test_safety` |
| `w4_safety_peaks` | W4 | i2/capture/safety.py:60 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_safety` |
| `w4_safety_roster` | W4 | i2/capture/safety.py:55 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_safety` |
| `w4_safety_rss` | W4 | i2/capture/safety.py:63 | safety_stop | `i2.tests.capture.test_capture.Capture.test_safety` |
| `w4_safety_slip` | W4 | i2/capture/safety.py:108 | safety_stop | `i2.tests.capture.test_capture.Capture.test_safety` |
| `w4_safety_usage` | W4 | i2/capture/safety.py:81 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reap` |
| `w4_same_raw` | W4 | i2/capture/storage.py:376 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_score_set` |
| `w4_score_review` | W4 | i2/capture/storage.py:375 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_score_set` |
| `w4_score_unreviewed` | W4 | i2/capture/storage.py:343 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_score_set` |
| `w4_seal_sticky` | W4 | moq-transport/src/i1/record.rs:297 | engineering_acceptance | `i1::record::w4_reservation` |
| `w4_series_attempt` | W4 | i2/capture/storage.py:283 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_bound` | W4 | i2/capture/storage.py:252 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_quota` |
| `w4_series_common` | W4 | i2/capture/storage.py:278 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_conserve` | W4 | i2/capture/storage.py:310 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_upgrade` |
| `w4_series_debit` | W4 | i2/capture/storage.py:362 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partial_write` |
| `w4_series_delta` | W4 | i2/capture/storage.py:309 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_upgrade` |
| `w4_series_failure` | W4 | i2/capture/storage.py:367 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_partial_write` |
| `w4_series_ledger` | W4 | i2/capture/storage.py:276 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_quota` |
| `w4_series_lock` | W4 | i2/capture/storage.py:311 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_upgrade` |
| `w4_series_media` | W4 | i2/capture/storage.py:57 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_native` | W4 | i2/capture/storage.py:316 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_order` | W4 | i2/capture/storage.py:247 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_pending` | W4 | i2/capture/storage.py:343 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_promote` | W4 | i2/capture/storage.py:259 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_release` | W4 | i2/capture/storage.py:258 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_setup` | W4 | i2/capture/storage.py:57 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_start` | W4 | i2/capture/storage.py:271 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_quota` |
| `w4_series_udp` | W4 | i2/capture/storage.py:58 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_reservations` |
| `w4_series_unique` | W4 | i2/capture/storage.py:294 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_upgrade` |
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
| `w4_storage_charge` | W4 | i2/capture/storage.py:439 | safety_stop | `i2.tests.capture.test_capture.Capture.test_churn` |
| `w4_storage_growth` | W4 | i2/capture/storage.py:360 | safety_stop | `i2.tests.capture.test_capture.Capture.test_quota` |
| `w4_storage_journal` | W4 | i2/capture/storage.py:197 | safety_stop | `i2.tests.capture.test_capture.Capture.test_native` |
| `w4_storage_limit` | W4 | i2/capture/storage.py:357 | safety_stop | `i2.tests.capture.test_capture.Capture.test_quota` |
| `w4_storage_picture` | W4 | i2/capture/storage.py:397 | safety_stop | `i2.tests.capture.test_capture.Capture.test_media` |
| `w4_storage_reserve` | W4 | i2/capture/storage.py:255 | safety_stop | `i2.tests.capture.test_capture.Capture.test_quota` |
| `w4_storage_store` | W4 | i2/capture/storage.py:404 | safety_stop | `i2.tests.capture.test_capture.Capture.test_media` |
| `w4_storage_task` | W4 | i2/capture/storage.py:450 | safety_stop | `i2.tests.capture.test_capture.Capture.test_churn` |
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
| `w4_wait_pictures` | W4 | i2/capture/storage.py:446 | safety_stop | `i2.tests.capture.test_capture.Capture.test_churn` |
| `w4_window_binding` | W4 | i2/capture/telemetry.py:157 | treatment_validity | `i2.tests.capture.test_capture.Capture.test_bins` |
| `w4_write_class` | W4 | i2/capture/telemetry.py:85 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_press_exposure` |
| `w4_writer_accept` | W4 | i2/capture/native.py:245 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w4_writer_all` | W4 | i2/capture/native.py:232 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w4_writer_id` | W4 | i2/capture/native.py:237 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w4_writer_offer` | W4 | i2/capture/native.py:231 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w4_writer_open` | W4 | i2/capture/native.py:242 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w4_writer_poll_seq` | W4 | i2/capture/native.py:125 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w4_writer_state` | W4 | i2/capture/native.py:246 | engineering_acceptance | `i2.tests.capture.test_capture.Capture.test_writer_join` |
| `w5_accepted` | W5 | i2/replay/work.py:271 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_jobs` |
| `w5_add` | W5 | i2/replay/sub.py:399 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_admission` | W5 | i2/replay/work.py:192 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_age_limit` | W5 | i2/replay/choice.py:156 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_attempt` | W5 | i2/validity/__init__.py:327 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_dependencies` |
| `w5_authority` | W5 | i2/validity/__init__.py:339 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_priority` |
| `w5_availability` | W5 | i2/replay/sub.py:226 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_barrier` | W5 | i2/replay/__init__.py:123 | treatment_validity | `i2.tests.replay.test_join.Joined.test_barriers` |
| `w5_base` | W5 | i2/replay/choice.py:68 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_bitmap` | W5 | i2/replay/choice.py:113 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_blind` | W5 | i2/replay/choice.py:54 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_bound` | W5 | i2/replay/evidence.py:369 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_boundary` | W5 | i2/validity/__init__.py:146 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_final` |
| `w5_budget` | W5 | i2/replay/choice.py:60 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_cancel` | W5 | i2/replay/work.py:76 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_cause` | W5 | i2/replay/sub.py:246 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_censor` | W5 | i2/replay/sub.py:406 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_useful` |
| `w5_chain` | W5 | i2/replay/__init__.py:105 | treatment_validity | `i2.tests.replay.test_join.Joined.test_exercises` |
| `w5_changes` | W5 | i2/replay/sub.py:302 | treatment_validity | `i2.tests.replay.test_join.Joined.test_changes` |
| `w5_charge` | W5 | i2/replay/work.py:41 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_charge` |
| `w5_churn` | W5 | i2/replay/choice.py:206 | engineering_acceptance | `i2.tests.replay.test_choices.Arithmetic.test_churn` |
| `w5_class` | W5 | i2/validity/__init__.py:212 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_scope` |
| `w5_cleanup` | W5 | i2/validity/__init__.py:148 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_final` |
| `w5_clone` | W5 | i2/replay/__init__.py:110 | treatment_validity | `i2.tests.replay.test_join.Joined.test_exercises` |
| `w5_closed` | W5 | i2/replay/work.py:374 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_jobs` |
| `w5_closure_path` | W5 | i2/replay/evidence.py:320 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_closure_time` | W5 | i2/replay/evidence.py:323 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_comparison` | W5 | i2/replay/__init__.py:196 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_comparison` |
| `w5_controls` | W5 | i2/replay/sub.py:184 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_setup` |
| `w5_cost` | W5 | i2/replay/work.py:279 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_coverage` | W5 | i2/replay/evidence.py:355 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_crossed` | W5 | i2/replay/evidence.py:242 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_cut_classes` | W5 | i2/replay/meter.py:353 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_cut_count` | W5 | i2/replay/meter.py:356 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_cyclic` | W5 | i2/replay/choice.py:27 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_deadline` | W5 | i2/replay/evidence.py:371 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_decision` | W5 | i2/replay/timing.py:185 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_trigger` |
| `w5_deferred` | W5 | i2/hook_merge.py:390 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_delays` | W5 | i2/replay/timing.py:328 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_dispatch` |
| `w5_delivery` | W5 | i2/replay/timing.py:113 | treatment_validity | `i2.tests.replay.test_join.Joined.test_history` |
| `w5_dependencies` | W5 | i2/validity/__init__.py:176 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_dependencies` |
| `w5_diagnostic` | W5 | i2/validity/__init__.py:290 | endpoint_availability | `i2.tests.replay.test_validity.Validity.test_priority` |
| `w5_diagnostic_role` | W5 | i2/replay/evidence.py:38 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_scope` |
| `w5_digest` | W5 | i2/replay/timing.py:187 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_trigger` |
| `w5_dispatch` | W5 | i2/replay/work.py:10 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_reentry` |
| `w5_disposal` | W5 | i2/replay/meter.py:357 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_cut` |
| `w5_duplicate` | W5 | i2/replay/work.py:10 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_reentry` |
| `w5_duplicate_edit` | W5 | i2/hook_merge.py:360 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_early` | W5 | i2/replay/link.py:75 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_link` |
| `w5_edge` | W5 | i2/replay/link.py:36 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_link` |
| `w5_effective` | W5 | i2/replay/sub.py:274 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_eligible` | W5 | i2/replay/choice.py:112 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_eligible_offer` | W5 | i2/replay/__init__.py:141 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_equal_g` | W5 | i2/replay/timing.py:181 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_equal_g` |
| `w5_exercise` | W5 | i2/replay/__init__.py:203 | engineering_acceptance | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_expected_jobs` | W5 | i2/replay/meter.py:281 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_exposure` | W5 | i2/replay/meter.py:131 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_external_role` | W5 | i2/validity/__init__.py:87 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_external` |
| `w5_external_witness` | W5 | i2/validity/__init__.py:88 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_external` |
| `w5_failure_origin` | W5 | i1/hooks.py:41 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_failure_origin` |
| `w5_failure_reason` | W5 | i1/hooks.py:59 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_failure_origin` |
| `w5_fence` | W5 | i2/replay/sub.py:28 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_intervals` |
| `w5_fifo` | W5 | i2/replay/timing.py:107 | treatment_validity | `i2.tests.replay.test_join.Joined.test_history` |
| `w5_fifo_stream` | W5 | i2/replay/work.py:308 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_terminal_stream` |
| `w5_first` | W5 | i2/replay/timing.py:131 | treatment_validity | `i2.tests.replay.test_join.Joined.test_history` |
| `w5_first_ready` | W5 | i2/replay/work.py:187 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_freeze_age` | W5 | i2/replay/timing.py:352 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_lags` |
| `w5_freeze_order` | W5 | i2/replay/timing.py:283 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_commit` |
| `w5_fresh` | W5 | i2/replay/choice.py:146 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_full` | W5 | i2/replay/choice.py:52 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_gain` | W5 | i2/replay/choice.py:186 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_gate_input` | W5 | i2/replay/work.py:166 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_grid` | W5 | i2/replay/meter.py:116 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_halo` | W5 | i2/replay/choice.py:65 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_historical` | W5 | i2/hook_merge.py:394 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_history` | W5 | i2/replay/choice.py:106 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_history_chain` | W5 | i2/replay/timing.py:125 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_commit` |
| `w5_hold` | W5 | i2/replay/choice.py:128 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_hold` |
| `w5_horizon` | W5 | i2/replay/sub.py:419 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_useful` |
| `w5_identity` | W5 | i2/replay/sub.py:126 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_setup` |
| `w5_index` | W5 | i2/validity/__init__.py:263 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_observation_scope` |
| `w5_ingress` | W5 | i2/replay/work.py:139 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_install_order` | W5 | i2/replay/sub.py:223 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_integration` | W5 | i2/replay/__init__.py:207 | engineering_acceptance | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_intent` | W5 | i2/replay/timing.py:195 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_trigger` |
| `w5_intent_gap` | W5 | i2/replay/sub.py:397 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_useful` |
| `w5_invalid` | W5 | i2/validity/__init__.py:310 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_scope` |
| `w5_inventory` | W5 | i2/replay/evidence.py:360 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_join` | W5 | i2/replay/work.py:80 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_join_sequence` | W5 | i2/replay/work.py:81 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_journal` | W5 | i2/replay/evidence.py:61 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_journal` |
| `w5_lag` | W5 | i2/replay/timing.py:31 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_lag_actual` | W5 | i2/replay/timing.py:27 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_lags` |
| `w5_lag_unknown` | W5 | i2/replay/timing.py:27 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_lags` |
| `w5_leak` | W5 | i2/replay/work.py:43 | safety_stop | `i2.tests.replay.test_evidence.Evidence.test_charge` |
| `w5_link` | W5 | i2/replay/__init__.py:245 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_pressure_absent` |
| `w5_local` | W5 | i2/replay/choice.py:126 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_locate` | W5 | i2/hook_merge.py:381 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_registry` |
| `w5_lock` | W5 | i2/replay/work.py:347 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_gates` |
| `w5_lost_object` | W5 | i2/replay/evidence.py:239 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_lost_object` |
| `w5_m6_bitmap` | W5 | i2/replay/__init__.py:199 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_manifest` | W5 | i2/replay/evidence.py:46 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_journal` |
| `w5_missing` | W5 | i2/replay/__init__.py:188 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_named_test` | W5 | i2/hook_merge.py:376 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_observation` | W5 | i2/replay/evidence.py:145 | endpoint_availability | `i2.tests.replay.test_validity.Validity.test_observation_scope` |
| `w5_obstruction` | W5 | i2/replay/work.py:19 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_shadow` |
| `w5_open` | W5 | i2/replay/work.py:266 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_order` | W5 | i2/replay/timing.py:68 | treatment_validity | `i2.tests.replay.test_join.Joined.test_history` |
| `w5_ordered` | W5 | i2/replay/sub.py:308 | treatment_validity | `i2.tests.replay.test_join.Joined.test_changes` |
| `w5_ordered_prefix` | W5 | i2/replay/work.py:410 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_jobs` |
| `w5_outcome` | W5 | i2/validity/__init__.py:319 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_priority` |
| `w5_own_delay` | W5 | i2/replay/timing.py:343 | treatment_validity | `i2.tests.replay.test_paths.Paths.test_live_lag_zero` |
| `w5_packet` | W5 | i2/replay/link.py:67 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_link` |
| `w5_pending` | W5 | i2/replay/meter.py:224 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_cut` |
| `w5_pending_reset` | W5 | i2/replay/meter.py:137 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_writer` |
| `w5_permission` | W5 | i2/replay/work.py:373 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_prefix` | W5 | i2/replay/work.py:275 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_pressure` | W5 | i2/replay/meter.py:123 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_prior` | W5 | i2/hook_merge.py:427 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_proof` | W5 | i2/replay/__init__.py:74 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_propagation` | W5 | i2/replay/timing.py:301 | treatment_validity | `i2.tests.replay.test_join.Joined.test_dispatch` |
| `w5_proxy` | W5 | i2/replay/meter.py:122 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_range` | W5 | i2/replay/sub.py:211 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_reentry` |
| `w5_raw_sequence` | W5 | i2/replay/evidence.py:217 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_reach` | W5 | i2/replay/sub.py:22 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_intervals` |
| `w5_receipt` | W5 | i2/replay/evidence.py:290 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_recommend` | W5 | i2/replay/__init__.py:59 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_recovery` | W5 | i2/replay/choice.py:186 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_ties` |
| `w5_refresh_age` | W5 | i2/replay/choice.py:156 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_hold` |
| `w5_register` | W5 | i2/hook_merge.py:413 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_registry` |
| `w5_registration` | W5 | i2/replay/timing.py:235 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_anchor_registration` |
| `w5_relay_suffix` | W5 | i2/replay/timing.py:165 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_commit` |
| `w5_repeat` | W5 | i2/validity/__init__.py:355 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_setup` |
| `w5_reports` | W5 | i2/replay/__init__.py:99 | treatment_validity | `i2.tests.replay.test_join.Joined.test_exercises` |
| `w5_retention` | W5 | i2/replay/choice.py:100 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_retry` | W5 | i2/validity/__init__.py:314 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_setup` |
| `w5_reverse` | W5 | i2/replay/timing.py:11 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_equal_g` |
| `w5_safety` | W5 | i2/validity/__init__.py:299 | safety_stop | `i2.tests.replay.test_validity.Validity.test_priority` |
| `w5_sample_grid` | W5 | i2/replay/meter.py:97 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_writer` |
| `w5_schedule` | W5 | i2/replay/choice.py:11 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_hold` |
| `w5_scope` | W5 | i2/validity/__init__.py:241 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_dependencies` |
| `w5_service` | W5 | i2/validity/__init__.py:216 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_service` |
| `w5_settled_bitmap` | W5 | i2/replay/__init__.py:79 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_cut_inventory` |
| `w5_settlement` | W5 | i2/replay/meter.py:260 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_cut` |
| `w5_setup` | W5 | i2/replay/sub.py:111 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_setup` |
| `w5_shadow` | W5 | i2/replay/choice.py:141 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_shadow` |
| `w5_shared` | W5 | i2/replay/evidence.py:100 | treatment_validity | `i2.tests.replay.test_evidence.Evidence.test_empty` |
| `w5_sibling` | W5 | i2/replay/__init__.py:129 | treatment_validity | `i2.tests.replay.test_join.Joined.test_barriers` |
| `w5_skip` | W5 | i2/replay/choice.py:61 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_fixed` |
| `w5_skip_choice` | W5 | i2/replay/work.py:436 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_shadow` |
| `w5_skip_group` | W5 | i2/replay/sub.py:417 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_useful` |
| `w5_span` | W5 | i2/replay/evidence.py:255 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_span` |
| `w5_startup` | W5 | i2/replay/choice.py:50 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_arms` |
| `w5_supplier` | W5 | i2/replay/sub.py:412 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_suppliers` | W5 | i2/replay/evidence.py:304 | treatment_validity | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_suppressed` | W5 | i2/replay/__init__.py:113 | treatment_validity | `i2.tests.replay.test_join.Joined.test_exercises` |
| `w5_switch_chain` | W5 | i2/replay/sub.py:173 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_switch_taint` | W5 | i2/replay/sub.py:323 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_versions` |
| `w5_syntax` | W5 | i2/hook_merge.py:365 | engineering_acceptance | `i2.tests.replay.test_merge.Merge.test_integrity` |
| `w5_tail` | W5 | i2/replay/work.py:281 | treatment_validity | `i2.tests.replay.test_join.Joined.test_physical` |
| `w5_tail_span` | W5 | i2/replay/meter.py:273 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_cut` |
| `w5_terminal` | W5 | i2/replay/evidence.py:324 | endpoint_availability | `i2.tests.replay.test_evidence.Evidence.test_receiver` |
| `w5_terminal_ref` | W5 | i2/replay/evidence.py:322 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_crossed` |
| `w5_timer` | W5 | i2/replay/link.py:102 | treatment_validity | `i2.tests.replay.test_meter.Meter.test_link` |
| `w5_timer_exercise` | W5 | i2/replay/link.py:77 | engineering_acceptance | `i2.tests.replay.test_findings.Findings.test_comparison` |
| `w5_timer_proof` | W5 | i2/replay/link.py:114 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_boundary` |
| `w5_transition` | W5 | i2/replay/sub.py:348 | endpoint_availability | `i2.tests.replay.test_join.Joined.test_add` |
| `w5_trigger_site` | W5 | i2/replay/timing.py:278 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_commit` |
| `w5_truth` | W5 | i2/replay/choice.py:170 | endpoint_availability | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_unique_validation` | W5 | i2/replay/evidence.py:287 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_span` |
| `w5_unrepresented` | W5 | i2/validity/__init__.py:325 | endpoint_availability | `i2.tests.replay.test_findings.Findings.test_unrepresented` |
| `w5_versions` | W5 | i2/replay/sub.py:312 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_versions` |
| `w5_veto` | W5 | i2/validity/__init__.py:204 | safety_stop | `i2.tests.replay.test_findings.Findings.test_service` |
| `w5_wait` | W5 | i2/replay/meter.py:139 | engineering_acceptance | `i2.tests.replay.test_meter.Meter.test_m6` |
| `w5_water` | W5 | i2/replay/choice.py:115 | treatment_validity | `i2.tests.replay.test_choices.Choices.test_endpoints` |
| `w5_withdrawal` | W5 | i2/replay/sub.py:255 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_switch` |
| `w5_writer_lifetime` | W5 | i2/replay/work.py:234 | treatment_validity | `i2.tests.replay.test_findings.Findings.test_jobs` |
| `w6_active_exercise` | W6 | i2/link/replay.py:37 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_active_reads` | W6 | i2/link/media.py:89 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_actual_debit` | W6 | i2/link/replay.py:213 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_admission_predicate` | W6 | i2/link/replay.py:191 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_admission_time` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:258 | treatment_validity | `receive_and_fresh_timer` |
| `w6_ample_bps` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:36 | treatment_validity | `settings_and_offers` |
| `w6_artifact_hashes` | W6 | i2/link/suite.py:351 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_handoff` |
| `w6_burst_boundary` | W6 | i2/link/verify.py:156 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_stimulus_groups` |
| `w6_burst_count` | W6 | i2/link/verify.py:145 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_stimulus_groups` |
| `w6_busy_fraction` | W6 | i2/link/verify.py:71 | engineering_acceptance | `i2.tests.link.test_link.Link.test_thresholds` |
| `w6_busy_integration` | W6 | i2/link/verify.py:91 | engineering_acceptance | `i2.tests.link.test_link.Link.test_windows` |
| `w6_byte_limit` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:124 | treatment_validity | `bounds_and_evidence` |
| `w6_capture_stages` | W6 | i2/link/suite.py:249 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_remaining_stages` |
| `w6_carrier_interval` | W6 | i2/link/media.py:105 | treatment_validity | `i2.tests.link.test_link.Evidence.test_leg_totals` |
| `w6_carry_credit` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:146 | treatment_validity | `split_credit` |
| `w6_ceiling_wait` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:150 | treatment_validity | `low_deadline` |
| `w6_check_profile` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:30 | treatment_validity | `settings_and_offers` |
| `w6_checked_controls` | W6 | i2/link/suite.py:287 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_checked_order` | W6 | i2/link/suite.py:162 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_classify_idle` | W6 | i2/link/replay.py:254 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_cleanup_reserve` | W6 | i2/link/suite.py:34 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_intent_expiry` |
| `w6_clock_order` | W6 | i2/link/replay.py:152 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_completion_clock` | W6 | i2/link/suite.py:323 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_post_write_wall` |
| `w6_completion_fsync` | W6 | i2/link/suite.py:325 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_post_write_wall` |
| `w6_control_absence` | W6 | i2/link/suite.py:127 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_interruption` |
| `w6_control_identity` | W6 | i2/link/suite.py:144 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_control_names` | W6 | i2/link/suite.py:121 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_control_inventory` |
| `w6_control_seal` | W6 | i2/link/suite.py:173 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_control_inventory` |
| `w6_credit_clamp` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:137 | treatment_validity | `split_credit` |
| `w6_crossing_edge` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:247 | treatment_validity | `receive_and_fresh_timer` |
| `w6_crossing_order` | W6 | i2/link/media.py:81 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_crossing_ref` | W6 | i2/link/media.py:61 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_cut_inventory` | W6 | i2/link/media.py:87 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_cut_serial` | W6 | i2/link/media.py:64 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_cut_tie` | W6 | i2/link/media.py:63 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_cut_unique` | W6 | i2/link/media.py:61 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_cutoff` | W6 | i2/link/verify.py:269 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_debit_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:210 | treatment_validity | `low_deadline` |
| `w6_decision_floor` | W6 | i2/link/verify.py:205 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_endpoint_chronology` |
| `w6_destination` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:39 | treatment_validity | `peer_and_rx_checks` |
| `w6_destination_cut` | W6 | i2/link/media.py:37 | treatment_validity | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_direct_exercise` | W6 | i2/link/media.py:99 | treatment_validity | `i2.tests.link.test_link.Evidence.test_leg_totals` |
| `w6_direct_ports` | W6 | i2/link/protocol.py:13 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_direction_marker` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:33 | engineering_acceptance | `endpoint_actions` |
| `w6_distinct_run` | W6 | i2/link/media.py:125 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_drain` | W6 | i2/link/replay.py:269 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_edge_backlog` |
| `w6_drain_ack` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:77 | engineering_acceptance | `endpoint_actions` |
| `w6_drain_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:265 | treatment_validity | `synthetic_suites` |
| `w6_drain_signal` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:188 | treatment_validity | `limits_and_failures` |
| `w6_drop_tail` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:239 | treatment_validity | `credit_and_ties` |
| `w6_durability_pin` | W6 | i2/link/protocol.py:84 | engineering_acceptance | `i2.tests.link.test_link.Link.test_protocol_pin` |
| `w6_earliest_arm` | W6 | i2/link/verify.py:300 | engineering_acceptance | `i2.tests.link.test_saved.Saved.test_actual_udp_replay` |
| `w6_earliest_service` | W6 | i2/link/replay.py:22 | treatment_validity | `i2.tests.link.test_link.Link.test_deadlines` |
| `w6_early_ingress` | W6 | i2/link/verify.py:156 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_stimulus_groups` |
| `w6_edge_apply` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:193 | treatment_validity | `credit_and_ties` |
| `w6_edge_backlog` | W6 | i2/link/replay.py:155 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_edge_backlog` |
| `w6_edge_balance` | W6 | i2/link/replay.py:158 | treatment_validity | `i2.tests.link.test_link.Link.test_edge` |
| `w6_edge_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:195 | treatment_validity | `credit_and_ties` |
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
| `w6_fifo_order` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:256 | treatment_validity | `credit_and_ties` |
| `w6_fifo_service` | W6 | i2/link/replay.py:211 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_final_burst` | W6 | i2/link/verify.py:151 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_stimulus_groups` |
| `w6_final_profile` | W6 | i2/link/protocol.py:27 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_fit_stimulus` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:18 | engineering_acceptance | `settings_and_offers` |
| `w6_fresh_review` | W6 | i2/link/suite.py:68 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_crash_and_retry` |
| `w6_fresh_timer` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:269 | treatment_validity | `receive_and_fresh_timer` |
| `w6_guard_action` | W6 | i2/link/suite.py:282 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_guard_action` |
| `w6_handoff_event` | W6 | i2/link/suite.py:356 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_handoff` |
| `w6_handoff_shape` | W6 | i2/link/media.py:115 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_head_recompute` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:254 | treatment_validity | `low_deadline` |
| `w6_head_wake` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:155 | treatment_validity | `low_deadline` |
| `w6_header` | W6 | i2/link/verify.py:264 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_housekeeping` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:153 | treatment_validity | `credit_and_ties` |
| `w6_immediate_recheck` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:147 | treatment_validity | `empty_loopback_fd` |
| `w6_independent_replay` | W6 | i2/link/suite.py:350 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_handoff` |
| `w6_ingress_carrier` | W6 | i2/link/media.py:103 | treatment_validity | `i2.tests.link.test_link.Evidence.test_leg_totals` |
| `w6_ingress_time` | W6 | i2/link/verify.py:199 | engineering_acceptance | `i2.tests.link.test_link.Link.test_traffic` |
| `w6_inode` | W6 | i2/link/verify.py:57 | engineering_acceptance | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_input_clocks` | W6 | i2/link/replay.py:182 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_receipt_clock` |
| `w6_input_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:258 | treatment_validity | `credit_and_ties` |
| `w6_input_rate` | W6 | i2/link/verify.py:70 | engineering_acceptance | `i2.tests.link.test_link.Link.test_thresholds` |
| `w6_intent_arm` | W6 | i2/link/suite.py:198 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_intent_arm_return` |
| `w6_intent_event` | W6 | i2/link/suite.py:152 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_intent_guard` | W6 | i2/link/suite.py:241 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_before_intent` |
| `w6_interrupt` | W6 | i2/link/suite.py:210 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_crash_and_retry` |
| `w6_interrupted_grades` | W6 | i2/link/suite.py:292 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_interruption` |
| `w6_interrupted_overrun` | W6 | i2/link/suite.py:280 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_interrupted_overrun` |
| `w6_inventory_error` | W6 | i2/link/suite.py:304 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_unreadable_inventory` |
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
| `w6_no_resume` | W6 | i2/link/suite.py:227 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_orphaned_history` |
| `w6_normalized_debit` | W6 | i2/link/replay.py:226 | treatment_validity | `i2.tests.link.test_link.Evidence.test_event_emissions` |
| `w6_normalized_propagation` | W6 | i2/link/replay.py:133 | treatment_validity | `i2.tests.link.test_link.Evidence.test_event_emissions` |
| `w6_normalized_queue` | W6 | i2/link/replay.py:202 | treatment_validity | `i2.tests.link.test_link.Evidence.test_event_emissions` |
| `w6_normalized_send` | W6 | i2/link/replay.py:241 | treatment_validity | `i2.tests.link.test_link.Evidence.test_event_emissions` |
| `w6_normalized_timer` | W6 | i2/link/replay.py:261 | treatment_validity | `i2.tests.link.test_link.Evidence.test_event_emissions` |
| `w6_offer_time` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:63 | engineering_acceptance | `endpoint_actions` |
| `w6_ordered_intent` | W6 | i2/link/suite.py:151 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_orphan_evidence` | W6 | i2/link/suite.py:278 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_orphaned_history` |
| `w6_outbound_bytes` | W6 | i2/link/media.py:87 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_outbound_clock` | W6 | i2/link/media.py:74 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_outbound_cut` | W6 | i2/link/media.py:76 | treatment_validity | `i2.tests.link.test_fixes.Boundaries.test_outbound_cuts` |
| `w6_outbound_reconciliation` | W6 | i2/link/media.py:106 | treatment_validity | `i2.tests.link.test_saved.Saved.test_media` |
| `w6_outcome_fsync` | W6 | i2/link/suite.py:322 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_post_write_wall` |
| `w6_overflow` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:54 | treatment_validity | `peer_and_rx_checks` |
| `w6_oversize` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:235 | treatment_validity | `limits_and_failures` |
| `w6_packet_bound` | W6 | i2/link/replay.py:183 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_packet_limit` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:124 | treatment_validity | `bounds_and_evidence` |
| `w6_packet_uniqueness` | W6 | i2/link/replay.py:184 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_peak_pattern` | W6 | i2/link/protocol.py:59 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_peak_rule` | W6 | i2/link/verify.py:115 | engineering_acceptance | `i2.tests.link.test_link.Link.test_peak_and_preload` |
| `w6_peak_sink` | W6 | i2/link/verify.py:113 | engineering_acceptance | `i2.tests.link.test_link.Link.test_peak_and_preload` |
| `w6_peak_stimulus` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:20 | engineering_acceptance | `settings_and_offers` |
| `w6_peer_validation` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:46 | treatment_validity | `peer_and_rx_checks` |
| `w6_pending` | W6 | i2/link/suite.py:218 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_guard` |
| `w6_percentile` | W6 | i2/link/replay.py:29 | treatment_validity | `i2.tests.link.test_link.Link.test_tails` |
| `w6_persist_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:113 | treatment_validity | `bounds_and_evidence` |
| `w6_pinned_binding` | W6 | i2/link/suite.py:138 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_platform_block` | W6 | i2/link/suite.py:85 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_preflight` |
| `w6_platform_readback` | W6 | i2/link/protocol.py:66 | engineering_acceptance | `i2.tests.link.test_link.Link.test_protocol_pin` |
| `w6_platform_request` | W6 | i2/link/protocol.py:65 | engineering_acceptance | `i2.tests.link.test_link.Link.test_protocol_pin` |
| `w6_poll_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:276 | treatment_validity | `low_deadline` |
| `w6_poll_timeout` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:148 | treatment_validity | `empty_loopback_fd` |
| `w6_positive_edges` | W6 | i2/link/verify.py:76 | engineering_acceptance | `i2.tests.link.test_link.Link.test_windows` |
| `w6_post_parse_clock` | W6 | i2/link/replay.py:188 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_receipt_clock` |
| `w6_pre_spawn_wall` | W6 | i2/link/suite.py:91 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_preflight` |
| `w6_preload_cut` | W6 | i2/link/verify.py:104 | engineering_acceptance | `i2.tests.link.test_link.Link.test_peak_and_preload` |
| `w6_preload_epoch` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:46 | treatment_validity | `settings_and_offers` |
| `w6_preload_pattern` | W6 | i2/link/protocol.py:53 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_preload_peak` | W6 | i2/link/verify.py:102 | engineering_acceptance | `i2.tests.link.test_link.Link.test_peak_and_preload` |
| `w6_preload_service` | W6 | i2/link/verify.py:107 | engineering_acceptance | `i2.tests.link.test_link.Link.test_peak_and_preload` |
| `w6_preload_stimulus` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:19 | engineering_acceptance | `settings_and_offers` |
| `w6_pressure_bps` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:35 | treatment_validity | `settings_and_offers` |
| `w6_pressure_profile` | W6 | i2/link/protocol.py:26 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_previous_stop` | W6 | i2/link/suite.py:198 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_intent_arm_return` |
| `w6_prior_completion` | W6 | i2/link/suite.py:62 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_post_write_wall` |
| `w6_priority_order` | W6 | i2/link/replay.py:178 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_probe_edges` | W6 | i2/link/protocol.py:38 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_probe_ports` | W6 | i2/link/protocol.py:12 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_probe_rise` | W6 | i2/link/protocol.py:36 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_proof_clock` | W6 | i2/link/media.py:134 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_proof_event` | W6 | i2/link/media.py:127 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_proof_protocol` | W6 | i2/link/media.py:129 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_proof_settings` | W6 | i2/link/media.py:130 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_propagation_delay` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:126 | treatment_validity | `credit_and_ties` |
| `w6_propagation_order` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:218 | treatment_validity | `credit_and_ties` |
| `w6_propagation_wake` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:157 | treatment_validity | `low_deadline` |
| `w6_proved_loss` | W6 | i2/link/media.py:36 | treatment_validity | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_queue_witness` | W6 | i2/link/replay.py:200 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_raw_receipt` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:232 | treatment_validity | `receive_and_fresh_timer` |
| `w6_raw_receipt_bounds` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:233 | treatment_validity | `proxy_guard_boundaries` |
| `w6_read_seal` | W6 | i2/link/media.py:37 | treatment_validity | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_readback` | W6 | i2/link/verify.py:55 | engineering_acceptance | `i2.tests.link.test_link.Link.test_sockets` |
| `w6_reap_time` | W6 | i2/link/suite.py:199 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_intent_arm_return` |
| `w6_receipt_bound` | W6 | i2/link/verify.py:204 | engineering_acceptance | `i2.tests.link.test_link.Link.test_traffic` |
| `w6_recheck` | W6 | i2/link/replay.py:249 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_record_ceiling` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:111 | treatment_validity | `bounds_and_evidence` |
| `w6_request` | W6 | i2/link/replay.py:247 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_requested_buffer` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:9 | treatment_validity | `empty_loopback_fd` |
| `w6_reserve_sequence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:109 | treatment_validity | `bounds_and_evidence` |
| `w6_retain_failure` | W6 | i2/link/suite.py:297 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_interruption` |
| `w6_retain_previous` | W6 | i2/link/suite.py:171 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_outcome_substitution` |
| `w6_retry_only_on_failure` | W6 | i2/link/suite.py:62 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_handoff` |
| `w6_return_guard` | W6 | i2/link/suite.py:254 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_return_guard` |
| `w6_return_order` | W6 | i2/link/suite.py:157 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_history_order` |
| `w6_reverse_service` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:252 | treatment_validity | `credit_and_ties` |
| `w6_review_digest` | W6 | i2/link/media.py:116 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_review_required` | W6 | i2/link/suite.py:331 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_handoff` |
| `w6_run_all` | W6 | i2/link/suite.py:210 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_remaining_stages` |
| `w6_rx_ancillary` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:129 | treatment_validity | `receive_boundary` |
| `w6_rx_control_length` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:128 | treatment_validity | `receive_boundary` |
| `w6_rx_data` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:136 | treatment_validity | `receive_boundary` |
| `w6_rx_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:89 | engineering_acceptance | `endpoint_actions` |
| `w6_rx_marker` | W6 | i2/link/verify.py:162 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_rx_marker` |
| `w6_rx_peer` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:135 | treatment_validity | `receive_boundary` |
| `w6_rx_return_clock` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:122 | treatment_validity | `receive_boundary` |
| `w6_rx_stamp` | W6 | i2/link/verify.py:193 | engineering_acceptance | `i2.tests.link.test_link.Link.test_traffic` |
| `w6_same_profile` | W6 | i2/link/suite.py:66 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_crash_and_retry` |
| `w6_saturated_pattern` | W6 | i2/link/protocol.py:48 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_saturated_stimulus` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:17 | engineering_acceptance | `settings_and_offers` |
| `w6_saturation_epoch` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:45 | treatment_validity | `settings_and_offers` |
| `w6_saved_integrity` | W6 | i2/link/verify.py:240 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_send_decision` | W6 | i2/link/replay.py:236 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_late_dispatch` |
| `w6_send_due` | W6 | i2/link/replay.py:230 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_send_evidence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:225 | treatment_validity | `credit_and_ties` |
| `w6_send_gap` | W6 | i2/link/replay.py:233 | treatment_validity | `i2.tests.link.test_link.Evidence.test_gaps` |
| `w6_send_order` | W6 | i2/link/replay.py:232 | treatment_validity | `i2.tests.link.test_fixes.Replay.test_isolated_defects` |
| `w6_separate_offers` | W6 | i2/link/verify.py:154 | engineering_acceptance | `i2.tests.link.test_fixes.Replay.test_stimulus_groups` |
| `w6_sequence_marker` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:26 | engineering_acceptance | `endpoint_actions` |
| `w6_service_bins` | W6 | i2/link/replay.py:83 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_service_gap` | W6 | i2/link/replay.py:214 | treatment_validity | `i2.tests.link.test_link.Evidence.test_gaps` |
| `w6_service_rate` | W6 | i2/link/replay.py:209 | treatment_validity | `i2.tests.link.test_link.Link.test_replay` |
| `w6_shaped_fifo` | W6 | i2/link/protocol.py:40 | engineering_acceptance | `i2.tests.link.test_link.Link.test_settings` |
| `w6_short_send` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:62 | treatment_validity | `peer_and_rx_checks` |
| `w6_signed_handoff` | W6 | i2/link/suite.py:177 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_handoff` |
| `w6_signed_media` | W6 | i2/link/media.py:128 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_sink_rate` | W6 | i2/link/verify.py:69 | engineering_acceptance | `i2.tests.link.test_link.Link.test_thresholds` |
| `w6_size_marker` | W6 | skew-moq-spike/src/bin/i2_proxy/probes.rs:27 | engineering_acceptance | `endpoint_actions` |
| `w6_socket_lifetime` | W6 | i2/link/verify.py:296 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_socket_send` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:221 | treatment_validity | `synthetic_suites` |
| `w6_socket_terminal` | W6 | skew-moq-spike/src/bin/i2_proxy/socket.rs:88 | treatment_validity | `empty_loopback_fd` |
| `w6_source_inventory` | W6 | i2/link/protocol.py:89 | engineering_acceptance | `i2.tests.link.test_link.Link.test_protocol_pin` |
| `w6_spawn_veto` | W6 | i2/link/suite.py:245 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_intent_expiry` |
| `w6_spawn_wall` | W6 | i2/link/suite.py:245 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_intent_expiry` |
| `w6_stage_errors` | W6 | i2/link/suite.py:251 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_remaining_stages` |
| `w6_stage_files` | W6 | i2/link/verify.py:283 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_stage_guard` | W6 | i2/link/suite.py:236 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_before_intent` |
| `w6_stage_identity` | W6 | i2/link/verify.py:266 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_stage_loss` | W6 | i2/link/verify.py:268 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_stage_pin` | W6 | i2/link/verify.py:264 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_stage_return` | W6 | i2/link/suite.py:253 | engineering_acceptance | `i2.tests.link.test_fixes.History.test_interruption` |
| `w6_stage_settings` | W6 | i2/link/verify.py:274 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_stage_traffic` | W6 | i2/link/verify.py:287 | engineering_acceptance | `i2.tests.link.test_saved.Saved.test_actual_udp_replay` |
| `w6_stage_wall` | W6 | i2/link/verify.py:276 | engineering_acceptance | `i2.tests.link.test_link.Evidence.test_sealed_stage` |
| `w6_step_bps` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:37 | treatment_validity | `settings_and_offers` |
| `w6_suite_number` | W6 | i2/link/media.py:124 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_suite_profile` | W6 | i2/link/media.py:125 | treatment_validity | `i2.tests.link.test_link.Evidence.test_media_proof` |
| `w6_suite_try` | W6 | i2/link/suite.py:42 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_preflight` |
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
| `w6_unstarted_stages` | W6 | i2/link/suite.py:99 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_preflight` |
| `w6_veto` | W6 | i2/link/suite.py:63 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_guard` |
| `w6_wake_minimum` | W6 | i2/link/replay.py:48 | treatment_validity | `i2.tests.link.test_link.Link.test_deadlines` |
| `w6_wall_cap` | W6 | i2/link/suite.py:304 | engineering_acceptance | `i2.tests.link.test_link.Reservations.test_wall` |
| `w6_watchdog` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:164 | treatment_validity | `watchdog_crossings` |
| `w6_watchdog_done` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:266 | treatment_validity | `proxy_guard_boundaries` |
| `w6_watchdog_fence` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:188 | treatment_validity | `proxy_guard_boundaries` |
| `w6_watchdog_poll` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:275 | treatment_validity | `watchdog_crossings` |
| `w6_watchdog_receive` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:228 | treatment_validity | `proxy_guard_boundaries` |
| `w6_watchdog_send` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:219 | treatment_validity | `proxy_guard_boundaries` |
| `w6_watchdog_sent` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:222 | treatment_validity | `proxy_guard_boundaries` |
| `w6_watchdog_sleep` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:273 | treatment_validity | `limits_and_failures` |
| `w6_whole_debit` | W6 | skew-moq-spike/src/bin/i2_proxy/link.rs:205 | treatment_validity | `low_deadline` |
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
| `w8_abort_withhold` | W8 | i2/entry/supervisor.py:293 | treatment_validity | `i2.tests.entry.test_supervisor.Attempts.test_delayed_last_role` |
| `w8_admit_cap` | W8 | i2/entry/live.py:218 | safety_stop | `i2.tests.entry.test_budget.Shares.test_admit_conditions` |
| `w8_advance_reaped` | W8 | i2/entry/progression.py:41 | safety_stop | `i2.tests.entry.test_progression.Progression.test_entered_advance` |
| `w8_audit_clean` | W8 | i2/entry/setup.py:288 | safety_stop | `i2.tests.entry.test_release.GuardFindings.test_unclean_guard_holds` |
| `w8_audit_concordance` | W8 | i2/entry/setup.py:430 | treatment_validity | `i2.tests.entry.test_release.Audit.test_discordant_cause` |
| `w8_audit_early_spawn` | W8 | i2/entry/setup.py:191 | treatment_validity | `i2.tests.entry.test_release.EarlySpawn.test_spawn_before_b` |
| `w8_audit_end_record` | W8 | i2/entry/setup.py:381 | treatment_validity | `i2.tests.entry.test_release.Entered.test_foreign_end` |
| `w8_audit_epoch` | W8 | i2/entry/setup.py:292 | safety_stop | `i2.tests.entry.test_release.GuardFindings.test_foreign_guard_epoch` |
| `w8_audit_exit_generation` | W8 | i2/entry/setup.py:200 | treatment_validity | `i2.tests.entry.test_release.Conflicts.test_exit_identity_conflict` |
| `w8_audit_fault` | W8 | i2/entry/setup.py:290 | safety_stop | `i2.tests.entry.test_release.GuardFindings.test_guard_fault_holds` |
| `w8_audit_hold` | W8 | i2/entry/setup.py:47 | treatment_validity | `i2.tests.entry.test_release.Entered.test_missing_end_holds` |
| `w8_audit_intent_manifest` | W8 | i2/entry/setup.py:224 | treatment_validity | `i2.tests.entry.test_release.Conflicts.test_foreign_launch_intent` |
| `w8_audit_intent_missing` | W8 | i2/entry/setup.py:223 | treatment_validity | `i2.tests.entry.test_release.Conflicts.test_launch_intent` |
| `w8_audit_late_join` | W8 | i2/entry/setup.py:267 | safety_stop | `i2.tests.entry.test_release.Entered.test_late_join_fault` |
| `w8_audit_missing_end` | W8 | i2/entry/setup.py:390 | treatment_validity | `i2.tests.entry.test_release.Entered.test_missing_end_holds` |
| `w8_audit_possible` | W8 | i2/entry/setup.py:440 | treatment_validity | `i2.tests.entry.test_release.Audit.test_possible_release` |
| `w8_audit_production` | W8 | i2/entry/setup.py:385 | treatment_validity | `i2.tests.entry.test_release.Conflicts.test_positive_end_conflict` |
| `w8_audit_reaped` | W8 | i2/entry/setup.py:272 | safety_stop | `i2.tests.entry.test_release.Audit.test_orphan_reap` |
| `w8_audit_reason` | W8 | i2/entry/setup.py:284 | safety_stop | `i2.tests.entry.test_release.GuardFindings.test_guard_deadline_holds` |
| `w8_audit_revocation` | W8 | i2/entry/setup.py:334 | treatment_validity | `i2.tests.entry.test_release.Conflicts.test_stale_revocation` |
| `w8_audit_sampler` | W8 | i2/entry/setup.py:286 | safety_stop | `i2.tests.entry.test_release.GuardFindings.test_failed_sampler_holds` |
| `w8_audit_seal_order` | W8 | i2/entry/setup.py:359 | treatment_validity | `i2.tests.entry.test_release.Conflicts.test_seal_after_exit` |
| `w8_audit_signalled` | W8 | i2/entry/setup.py:269 | safety_stop | `i2.tests.entry.test_release.Entered.test_watchdog_termination_fault` |
| `w8_audit_status` | W8 | i2/entry/setup.py:297 | safety_stop | `i2.tests.entry.test_release.GuardFindings.test_worker_fault_holds` |
| `w8_audit_synced` | W8 | i2/entry/release.py:444 | treatment_validity | `i2.tests.entry.test_release.Durable.test_durable_window` |
| `w8_audit_unreadable_ready` | W8 | i2/entry/setup.py:311 | treatment_validity | `i2.tests.entry.test_release.Conflicts.test_unreadable_ready` |
| `w8_audit_unsealed` | W8 | i2/entry/setup.py:365 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_unsealed` |
| `w8_audit_veto` | W8 | i2/entry/setup.py:306 | safety_stop | `i2.tests.entry.test_release.Audit.test_vetoed_withholding` |
| `w8_audit_zero` | W8 | i2/entry/setup.py:436 | treatment_validity | `i2.tests.entry.test_supervisor.Attempts.test_unsealed_exit` |
| `w8_auth_digest` | W8 | i2/entry/authority.py:78 | engineering_acceptance | `i2.tests.entry.test_authority.Authority.test_tampered` |
| `w8_auth_inputs` | W8 | i2/entry/authority.py:115 | engineering_acceptance | `i2.tests.entry.test_authority.Authority.test_scope` |
| `w8_auth_preload` | W8 | i2/entry/authority.py:130 | treatment_validity | `i2.tests.entry.test_authority.Spend.test_missing_record_creates_nothing` |
| `w8_auth_spend` | W8 | i2/entry/authority.py:138 | engineering_acceptance | `i2.tests.entry.test_authority.Authority.test_consume_once` |
| `w8_auth_spend_time` | W8 | i2/entry/authority.py:138 | treatment_validity | `i2.tests.entry.test_authority.Spend.test_spend_time_is_verified_time` |
| `w8_auth_veto` | W8 | i2/entry/authority.py:118 | safety_stop | `i2.tests.entry.test_authority.Authority.test_veto_blocks` |
| `w8_auth_veto_lock` | W8 | i2/entry/authority.py:131 | treatment_validity | `i2.tests.entry.test_authority.Spend.test_veto_lock_spans_spend` |
| `w8_auth_window` | W8 | i2/entry/authority.py:117 | engineering_acceptance | `i2.tests.entry.test_authority.Authority.test_window` |
| `w8_boot_mark` | W8 | i2/entry/authority.py:212 | treatment_validity | `i2.tests.entry.test_supervisor.Bootstrap.test_one_bootstrap_per_spend` |
| `w8_boot_slot` | W8 | i2/entry/authority.py:205 | treatment_validity | `i2.tests.entry.test_supervisor.Bootstrap.test_bootstrap_matches_slot` |
| `w8_boot_try` | W8 | i2/entry/authority.py:205 | treatment_validity | `i2.tests.entry.test_supervisor.Bootstrap.test_bootstrap_matches_try` |
| `w8_boot_unused` | W8 | i2/entry/authority.py:201 | treatment_validity | `i2.tests.entry.test_supervisor.Bootstrap.test_one_bootstrap_per_spend` |
| `w8_boot_veto` | W8 | i2/entry/authority.py:195 | treatment_validity | `i2.tests.entry.test_supervisor.Bootstrap.test_vetoed_bootstrap_refuses` |
| `w8_bootstrap_call` | W8 | i2/entry/live.py:366 | treatment_validity | `i2.tests.entry.test_supervisor.Bootstrap.test_unauthorized_bootstrap_refuses` |
| `w8_bound_framing` | W8 | i2/entry/live.py:199 | safety_stop | `i2.tests.entry.test_supervisor.Bootstrap.test_budget_refusal` |
| `w8_carried_wait` | W8 | i2/entry/readiness.py:298 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_pressure_carry` |
| `w8_child_kill` | W8 | i2/entry/supervisor.py:257 | safety_stop | `i2.tests.entry.test_supervisor.Attempts.test_stalled_and_orphan` |
| `w8_child_term` | W8 | i2/entry/supervisor.py:257 | safety_stop | `i2.tests.entry.test_supervisor.Attempts.test_stalled_and_orphan` |
| `w8_commit_alive` | W8 | i2/entry/release.py:245 | treatment_validity | `i2.tests.entry.test_release.Release.test_participant_exit` |
| `w8_commit_quota` | W8 | i2/entry/release.py:248 | safety_stop | `i2.tests.entry.test_release.Release.test_resource_readback` |
| `w8_commit_recorder` | W8 | i2/entry/release.py:240 | treatment_validity | `i2.tests.entry.test_boundaries.Publication.test_loss_blocks_quota` |
| `w8_commit_revoked` | W8 | i2/entry/release.py:244 | treatment_validity | `i2.tests.entry.test_release.Release.test_revoke_first` |
| `w8_commit_safety` | W8 | i2/entry/release.py:251 | safety_stop | `i2.tests.entry.test_release.Durable.test_stop_during_readback` |
| `w8_commit_veto` | W8 | i2/entry/release.py:247 | safety_stop | `i2.tests.entry.test_release.Release.test_veto_before` |
| `w8_due_observed` | W8 | i2/entry/release.py:385 | treatment_validity | `i2.tests.entry.test_release.Release.test_due_gate` |
| `w8_durable_synced` | W8 | i2/entry/release.py:280 | treatment_validity | `i2.tests.entry.test_release.Durable.test_durable_window` |
| `w8_event_profile` | W8 | i2/entry/release.py:127 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_full_structure` |
| `w8_exclusive_link` | W8 | i2/entry/release.py:271 | treatment_validity | `i2.tests.entry.test_release.Release.test_window_last` |
| `w8_exits_spawn_rows` | W8 | i2/entry/supervisor.py:800 | safety_stop | `i2.tests.entry.test_supervisor.Guarded.test_unsampled_child_in_inventory` |
| `w8_exits_subtree` | W8 | i2/entry/supervisor.py:840 | safety_stop | `i2.tests.entry.test_supervisor.Guarded.test_worker_reaped_helper` |
| `w8_exits_worker` | W8 | i2/entry/supervisor.py:813 | safety_stop | `i2.tests.entry.test_supervisor.Attempts.test_clean_entry` |
| `w8_failed_never_started` | W8 | i2/entry/supervisor.py:358 | treatment_validity | `i2.tests.entry.test_supervisor.Fds.test_spawn_failure_inventory` |
| `w8_first_bin` | W8 | i2/entry/supervisor.py:745 | safety_stop | `i2.tests.entry.test_supervisor.Launch.test_prepare_failure` |
| `w8_freeze_compare` | W8 | i2/entry/freeze.py:147 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_drift` |
| `w8_freeze_exe` | W8 | i2/entry/freeze.py:115 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_drift` |
| `w8_freeze_inside` | W8 | i2/entry/freeze.py:98 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_rejects_inside` |
| `w8_freeze_links` | W8 | i2/entry/freeze.py:75 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_rejects_links` |
| `w8_freeze_prep` | W8 | i2/entry/freeze.py:118 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_drift` |
| `w8_freeze_skip` | W8 | i2/entry/freeze.py:26 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_generate_verify` |
| `w8_gauge_live_roles` | W8 | i2/entry/supervisor.py:451 | safety_stop | `i2.tests.entry.test_supervisor.Freshness.test_absent_and_stale_gauge` |
| `w8_gauge_stale_loss` | W8 | i2/entry/supervisor.py:608 | safety_stop | `i2.tests.entry.test_supervisor.Freshness.test_absent_and_stale_gauge` |
| `w8_gauge_stale_window` | W8 | i2/entry/supervisor.py:450 | safety_stop | `i2.tests.entry.test_supervisor.Freshness.test_absent_and_stale_gauge` |
| `w8_guard_fault_reap` | W8 | i2/entry/supervisor.py:731 | safety_stop | `i2.tests.entry.test_supervisor.Guarded.test_guard_fault_reaps_worker` |
| `w8_guard_fault_record` | W8 | i2/entry/supervisor.py:729 | safety_stop | `i2.tests.entry.test_supervisor.Guarded.test_guard_fault_reaps_worker` |
| `w8_guard_orphans` | W8 | i2/entry/supervisor.py:764 | safety_stop | `i2.tests.entry.test_supervisor.Attempts.test_stalled_and_orphan` |
| `w8_guard_stop_worker` | W8 | i2/entry/supervisor.py:707 | safety_stop | `i2.tests.entry.test_supervisor.Attempts.test_safety_after_release` |
| `w8_handoff_audit` | W8 | i2/entry/release.py:449 | treatment_validity | `i2.tests.entry.test_release.Bound.test_attempt_copy_audit` |
| `w8_handoff_intact` | W8 | i2/entry/release.py:173 | treatment_validity | `i2.tests.entry.test_release.Bound.test_attempt_copy_audit` |
| `w8_handoff_precheck` | W8 | i2/entry/release.py:242 | treatment_validity | `i2.tests.entry.test_release.Bound.test_attempt_copy_bound` |
| `w8_hurry` | W8 | i2/entry/supervisor.py:355 | safety_stop | `i2.tests.entry.test_supervisor.Attempts.test_safety_after_release` |
| `w8_ladder_action` | W8 | i2/entry/readiness.py:525 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_action_scope` |
| `w8_ladder_veto` | W8 | i2/entry/readiness.py:212 | safety_stop | `i2.tests.entry.test_readiness.Ladder.test_veto` |
| `w8_late_commit` | W8 | i2/entry/release.py:262 | treatment_validity | `i2.tests.entry.test_release.Release.test_exit_after_stage` |
| `w8_late_deadline` | W8 | i2/entry/release.py:265 | treatment_validity | `i2.tests.entry.test_release.Staging.test_deadline_while_staging` |
| `w8_late_handoff` | W8 | i2/entry/release.py:264 | treatment_validity | `i2.tests.entry.test_release.HandoffStaging.test_handoff_changed_while_staging` |
| `w8_late_ready` | W8 | i2/entry/release.py:262 | treatment_validity | `i2.tests.entry.test_release.Staging.test_ready_changed_while_staging` |
| `w8_late_revoked` | W8 | i2/entry/release.py:263 | treatment_validity | `i2.tests.entry.test_release.Staging.test_revoked_while_staging` |
| `w8_late_safety` | W8 | i2/entry/release.py:264 | safety_stop | `i2.tests.entry.test_release.Staging.test_stop_while_staging` |
| `w8_ledger_bound` | W8 | i2/entry/live.py:363 | safety_stop | `i2.tests.entry.test_supervisor.Bootstrap.test_unbound_ledger_refuses` |
| `w8_lifecycle_once` | W8 | i2/entry/readiness.py:444 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_lifecycle_once` |
| `w8_lifecycle_wall` | W8 | i2/entry/readiness.py:261 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_lifecycle_wall` |
| `w8_listen_marker` | W8 | i2/entry/supervisor.py:54 | treatment_validity | `i2.tests.entry.test_supervisor.Order.test_dependency_order` |
| `w8_log_before_fork` | W8 | i2/entry/supervisor.py:664 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_guard_log` |
| `w8_media_us` | W8 | i2/entry/progression.py:78 | treatment_validity | `i2.tests.entry.test_boundaries.Evidence.test_elapsed` |
| `w8_never_started` | W8 | i2/entry/supervisor.py:359 | treatment_validity | `i2.tests.entry.test_supervisor.Attempts.test_listener_failure` |
| `w8_no_band` | W8 | i2/entry/readiness.py:422 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_no_third_and_no_band` |
| `w8_observe_deadline` | W8 | i2/entry/release.py:371 | treatment_validity | `i2.tests.entry.test_release.Release.test_observation` |
| `w8_offset_table` | W8 | i2/entry/timeline.py:55 | safety_stop | `i2.tests.entry.test_release.Offsets.test_offset_cross_check` |
| `w8_planned_census` | W8 | i2/entry/live.py:108 | safety_stop | `i2.tests.entry.test_supervisor.Bootstrap.test_budget_refusal` |
| `w8_planned_monitor` | W8 | i2/entry/live.py:125 | safety_stop | `i2.tests.entry.test_supervisor.Bootstrap.test_budget_refusal` |
| `w8_port_preflight` | W8 | i2/entry/live.py:358 | safety_stop | `i2.tests.entry.test_supervisor.Conflict.test_conflicting_port` |
| `w8_post_terminal` | W8 | i2/entry/release.py:461 | treatment_validity | `i2.tests.entry.test_release.Release.test_commit_first` |
| `w8_proxy_item` | W8 | i2/entry/live.py:189 | safety_stop | `i2.tests.entry.test_supervisor.Bootstrap.test_budget_refusal` |
| `w8_pub_bytes` | W8 | i1/launch.py:63 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_withheld` |
| `w8_pub_close` | W8 | i1/launch.py:56 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_directory_sync_failure` |
| `w8_pub_collision` | W8 | i1/launch.py:53 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_no_replace` |
| `w8_pub_directory_order` | W8 | i1/launch.py:53 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_synced_before_link` |
| `w8_pub_directory_sync` | W8 | i1/launch.py:54 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_directory_sync_failure` |
| `w8_pub_file_order` | W8 | i1/launch.py:50 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_synced_before_link` |
| `w8_pub_file_sync` | W8 | i1/launch.py:50 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_synced_before_link` |
| `w8_pub_flush` | W8 | i1/launch.py:49 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_synced_before_link` |
| `w8_pub_immutable` | W8 | i1/launch.py:62 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_withheld` |
| `w8_pub_link` | W8 | i1/launch.py:53 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_synced_before_link` |
| `w8_pub_lite` | W8 | i1/lite.py:267 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_lite_marker` |
| `w8_pub_lite_mode` | W8 | i1/launch.py:46 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_lite_marker` |
| `w8_pub_local` | W8 | i1/launch.py:46 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_synced_before_link` |
| `w8_pub_mode` | W8 | i1/launch.py:64 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_synced_before_link` |
| `w8_pub_unnamed` | W8 | i1/launch.py:46 | treatment_validity | `i2.tests.entry.test_immutable.Publication.test_sync_failure` |
| `w8_publish_row` | W8 | i2/entry/release.py:277 | treatment_validity | `i2.tests.entry.test_release.Release.test_lost_publication_row` |
| `w8_px_both_senders` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:106 | treatment_validity | `release::tests::fence_after_both_senders` |
| `w8_px_rate` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:47 | treatment_validity | `release::tests::fence_after_both_senders` |
| `w8_px_withheld_seal` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:345 | treatment_validity | `release::tests::forward_withheld` |
| `w8_q11_absent` | W8 | i2/entry/q11_paths.py:53 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_suppression` |
| `w8_q11_accepted_B` | W8 | i2/entry/q11_paths.py:55 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_suppression` |
| `w8_q11_admission` | W8 | i2/entry/q11_paths.py:122 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_admissions` | W8 | i2/entry/q11_paths.py:55 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_suppression` |
| `w8_q11_agreement` | W8 | i2/entry/q11.py:123 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_reduction` |
| `w8_q11_alias` | W8 | i2/entry/q11_paths.py:47 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_anchor` | W8 | i2/entry/q11_paths.py:39 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_bits` | W8 | i2/entry/q11_paths.py:19 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_bits` |
| `w8_q11_chain` | W8 | i2/entry/q11_paths.py:134 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_charges` | W8 | i2/entry/q11_paths.py:55 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_suppression` |
| `w8_q11_connections` | W8 | i2/entry/q11.py:38 | treatment_validity | `i2.tests.entry.test_q11.Series.test_missing_link` |
| `w8_q11_counts` | W8 | i2/entry/q11_paths.py:32 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_coverage` | W8 | i2/entry/q11_paths.py:54 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_suppression` |
| `w8_q11_decision` | W8 | i2/entry/q11_paths.py:97 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_delay` | W8 | i2/entry/q11_paths.py:142 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_deps` | W8 | i2/entry/q11.py:132 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_reduction` |
| `w8_q11_deviation` | W8 | i2/entry/q11.py:125 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_reduction` |
| `w8_q11_digest` | W8 | i2/entry/q11.py:48 | treatment_validity | `i2.tests.entry.test_q11.Series.test_identity` |
| `w8_q11_directory` | W8 | i2/entry/q11.py:37 | treatment_validity | `i2.tests.entry.test_q11.Series.test_identity` |
| `w8_q11_dry_state` | W8 | i2/entry/q11_dry.py:26 | treatment_validity | `i2.tests.entry.test_q11.Series.test_dry` |
| `w8_q11_dry_veto` | W8 | i2/entry/q11_dry.py:23 | treatment_validity | `i2.tests.entry.test_q11.Series.test_dry` |
| `w8_q11_elapsed` | W8 | i2/entry/q11.py:23 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_clock` |
| `w8_q11_frozen` | W8 | i2/entry/q11_paths.py:118 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_gap` | W8 | i2/entry/q11.py:32 | treatment_validity | `i2.tests.entry.test_q11.Series.test_gap` |
| `w8_q11_guard` | W8 | i2/entry/q11.py:58 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_close` |
| `w8_q11_inventory` | W8 | i2/entry/q11_paths.py:18 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_bits` |
| `w8_q11_l1` | W8 | i2/entry/q11_paths.py:72 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_late_veto` | W8 | i2/entry/q11.py:179 | treatment_validity | `i2.tests.entry.test_q11.Series.test_final_gate` |
| `w8_q11_ledger` | W8 | i2/entry/q11.py:30 | treatment_validity | `i2.tests.entry.test_q11.Series.test_identity` |
| `w8_q11_loss` | W8 | i2/entry/q11.py:75 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_capture` |
| `w8_q11_native` | W8 | i2/entry/q11.py:71 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_capture` |
| `w8_q11_next` | W8 | i2/entry/q11.py:38 | treatment_validity | `i2.tests.entry.test_q11.Series.test_missing_link` |
| `w8_q11_opens` | W8 | i2/entry/q11_paths.py:55 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_suppression` |
| `w8_q11_outcomes` | W8 | i2/entry/q11.py:141 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_reduction` |
| `w8_q11_overall` | W8 | i2/entry/q11.py:154 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_reduction` |
| `w8_q11_participants` | W8 | i2/entry/q11.py:60 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_close` |
| `w8_q11_pending` | W8 | i2/entry/q11.py:43 | treatment_validity | `i2.tests.entry.test_q11.Series.test_missing_link` |
| `w8_q11_phase` | W8 | i2/entry/q11_paths.py:26 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_pins` | W8 | i2/entry/q11.py:50 | treatment_validity | `i2.tests.entry.test_q11.Series.test_identity` |
| `w8_q11_polls` | W8 | i2/entry/q11_paths.py:55 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_suppression` |
| `w8_q11_prior` | W8 | i2/entry/q11.py:33 | treatment_validity | `i2.tests.entry.test_q11.Series.test_identity` |
| `w8_q11_receiver` | W8 | i2/entry/q11.py:97 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_capture` |
| `w8_q11_recheck` | W8 | i2/entry/q11.py:180 | treatment_validity | `i2.tests.entry.test_q11.Series.test_final_gate` |
| `w8_q11_recompute` | W8 | i2/entry/q11.py:59 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_close` |
| `w8_q11_reference` | W8 | i2/entry/q11_paths.py:67 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_replay` | W8 | i2/entry/q11.py:175 | treatment_validity | `i2.tests.entry.test_q11.Series.test_final_gate` |
| `w8_q11_reports` | W8 | i2/entry/q11_paths.py:144 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_roster` | W8 | i2/entry/q11.py:98 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_capture` |
| `w8_q11_scopes` | W8 | i2/entry/q11.py:151 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_reduction` |
| `w8_q11_seal` | W8 | i2/entry/q11.py:112 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_rows` |
| `w8_q11_selection` | W8 | i2/entry/q11_paths.py:53 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_suppression` |
| `w8_q11_sessions` | W8 | i2/entry/q11_paths.py:44 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_settled` | W8 | i2/entry/q11.py:101 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_capture` |
| `w8_q11_shadow` | W8 | i2/entry/q11_paths.py:54 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_suppression` |
| `w8_q11_shared` | W8 | i2/entry/q11_paths.py:128 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_sources` | W8 | i2/entry/q11.py:124 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_reduction` |
| `w8_q11_span` | W8 | i2/entry/q11.py:82 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_capture` |
| `w8_q11_spend` | W8 | i2/entry/q11.py:46 | treatment_validity | `i2.tests.entry.test_q11.Series.test_identity` |
| `w8_q11_stale` | W8 | i2/entry/q11.py:177 | treatment_validity | `i2.tests.entry.test_q11.Series.test_final_gate` |
| `w8_q11_startup` | W8 | i2/entry/q11_paths.py:99 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_tail` | W8 | i2/entry/q11.py:115 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_rows` |
| `w8_q11_tick` | W8 | i2/entry/q11_paths.py:138 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_transfer` | W8 | i2/entry/q11_paths.py:54 | treatment_validity | `i2.tests.entry.test_q11.Gate.test_suppression` |
| `w8_q11_usable` | W8 | i2/entry/q11_paths.py:114 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_veto` | W8 | i2/entry/q11.py:31 | treatment_validity | `i2.tests.entry.test_q11.Series.test_veto` |
| `w8_q11_writes` | W8 | i2/entry/q11_paths.py:76 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11_zero` | W8 | i2/entry/q11_paths.py:127 | treatment_validity | `i2.tests.entry.test_q11.Paths.test_chains` |
| `w8_q11op_a_result` | W8 | i2/entry/q11_operator.py:78 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_order` |
| `w8_q11op_a_review` | W8 | i2/entry/q11_operator.py:82 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_order` |
| `w8_q11op_a_spend` | W8 | i2/entry/q11_operator.py:79 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_identity` |
| `w8_q11op_active` | W8 | i2/entry/q11_operator.py:110 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_active` |
| `w8_q11op_advance` | W8 | i2/entry/q11_operator.py:74 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_grants` |
| `w8_q11op_argument` | W8 | i2/entry/q11_operator.py:147 | treatment_validity | `i2.tests.entry.test_q11_operator.Arguments.test_explicit` |
| `w8_q11op_argv` | W8 | i2/entry/q11_operator.py:150 | treatment_validity | `i2.tests.entry.test_q11_operator.Arguments.test_explicit` |
| `w8_q11op_b_begin` | W8 | i2/entry/q11_operator.py:108 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_recorded` |
| `w8_q11op_b_ready` | W8 | i2/entry/q11_operator.py:94 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_after_check` |
| `w8_q11op_b_result` | W8 | i2/entry/q11_operator.py:98 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_order` |
| `w8_q11op_b_spend` | W8 | i2/entry/q11_operator.py:107 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_identity` |
| `w8_q11op_begin_changed` | W8 | i2/entry/q11_operator.py:95 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_begin_changed` |
| `w8_q11op_bind` | W8 | i2/entry/q11_operator.py:129 | treatment_validity | `i2.tests.entry.test_q11_operator.Rehearsal.test_trace` |
| `w8_q11op_carried` | W8 | i2/entry/q11_operator.py:84 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_review` |
| `w8_q11op_case` | W8 | i2/entry/q11_operator.py:150 | treatment_validity | `i2.tests.entry.test_q11_operator.Arguments.test_explicit` |
| `w8_q11op_changed` | W8 | i2/entry/q11_operator.py:95 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_replaced` |
| `w8_q11op_checker` | W8 | i2/entry/q11_operator.py:90 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_checker` |
| `w8_q11op_child` | W8 | i2/entry/q11_operator.py:34 | treatment_validity | `i2.tests.entry.test_q11_operator.Arguments.test_child` |
| `w8_q11op_cursor` | W8 | i2/entry/q11_operator.py:73 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_series` |
| `w8_q11op_distinct` | W8 | i2/entry/q11_operator.py:75 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_grants` |
| `w8_q11op_history` | W8 | i2/entry/q11_operator.py:75 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_grants` |
| `w8_q11op_initial` | W8 | i2/entry/q11_operator.py:72 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_order` |
| `w8_q11op_inputs` | W8 | i2/entry/q11_operator.py:51 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_series` |
| `w8_q11op_ladder` | W8 | i2/entry/q11_operator.py:52 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_order` |
| `w8_q11op_mixed` | W8 | i2/entry/q11_operator.py:150 | treatment_validity | `i2.tests.entry.test_q11_operator.Arguments.test_explicit` |
| `w8_q11op_packet_begin_us` | W8 | i2/entry/q11_operator.py:91 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_binding` |
| `w8_q11op_packet_candidate` | W8 | i2/entry/q11_operator.py:91 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_binding` |
| `w8_q11op_packet_report` | W8 | i2/entry/q11_operator.py:91 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_binding` |
| `w8_q11op_packet_run` | W8 | i2/entry/q11_operator.py:91 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_binding` |
| `w8_q11op_packet_series` | W8 | i2/entry/q11_operator.py:91 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_binding` |
| `w8_q11op_pending` | W8 | i2/entry/q11_operator.py:84 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_review` |
| `w8_q11op_rc` | W8 | i2/entry/q11_operator.py:70 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_refusal` |
| `w8_q11op_reason` | W8 | i2/entry/q11_operator.py:90 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_checker` |
| `w8_q11op_renew` | W8 | i2/entry/q11_operator.py:63 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_sequence` |
| `w8_q11op_reversal` | W8 | i2/entry/q11_operator.py:109 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_result` |
| `w8_q11op_review` | W8 | i2/entry/q11_operator.py:84 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_review` |
| `w8_q11op_review_spend` | W8 | i2/entry/q11_operator.py:83 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_identity` |
| `w8_q11op_stop` | W8 | i2/entry/q11_operator.py:111 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_veto` |
| `w8_q11op_student` | W8 | i2/entry/q11_operator.py:150 | treatment_validity | `i2.tests.entry.test_q11_operator.Arguments.test_explicit` |
| `w8_q11op_synthetic` | W8 | i2/entry/q11_operator.py:147 | treatment_validity | `i2.tests.entry.test_q11_operator.Arguments.test_explicit` |
| `w8_q11op_veto` | W8 | i2/entry/q11_operator.py:66 | treatment_validity | `i2.tests.entry.test_q11_operator.Sequence.test_veto` |
| `w8_q11op_watch` | W8 | i2/entry/q11_operator.py:147 | treatment_validity | `i2.tests.entry.test_q11_operator.Arguments.test_explicit` |
| `w8_ready_deadline` | W8 | i2/entry/release.py:211 | treatment_validity | `i2.tests.entry.test_gate_observations.Published.test_ready_readback` |
| `w8_ready_grants` | W8 | i2/entry/release.py:216 | treatment_validity | `i2.tests.entry.test_gate_observations.Published.test_ready_readback` |
| `w8_ready_wait` | W8 | i2/entry/supervisor.py:335 | treatment_validity | `i2.tests.entry.test_supervisor.Attempts.test_delayed_last_role` |
| `w8_recompute_bounded` | W8 | i2/entry/live.py:405 | safety_stop | `i2.tests.entry.test_supervisor.Recompute.test_guard_timeout_no_inline_prepare` |
| `w8_recompute_kill` | W8 | i2/entry/live.py:267 | safety_stop | `i2.tests.entry.test_supervisor.Recompute.test_guard_timeout_no_inline_prepare` |
| `w8_records_auth_slot` | W8 | i2/entry/records.py:71 | treatment_validity | `i2.tests.entry.test_records.Synthetic.test_foreign_row_authorization` |
| `w8_records_auth_try` | W8 | i2/entry/records.py:69 | treatment_validity | `i2.tests.entry.test_records.Synthetic.test_foreign_authorization` |
| `w8_records_close` | W8 | i2/entry/records.py:175 | treatment_validity | `i2.tests.entry.test_records.Synthetic.test_wrong_close` |
| `w8_records_end_valid` | W8 | i2/entry/records.py:214 | treatment_validity | `i2.tests.entry.test_records.Synthetic.test_foreign_end` |
| `w8_records_facts_first` | W8 | i2/entry/records.py:278 | treatment_validity | `i2.tests.entry.test_records.Synthetic.test_failed_export_keeps_entry` |
| `w8_records_gap_entry` | W8 | i2/entry/records.py:284 | treatment_validity | `i2.tests.entry.test_records.Synthetic.test_failed_export_keeps_entry` |
| `w8_records_grid` | W8 | i2/entry/records.py:94 | safety_stop | `i2.tests.entry.test_records.Synthetic.test_truncated_series_not_attested` |
| `w8_records_intent` | W8 | i2/entry/records.py:133 | treatment_validity | `i2.tests.entry.test_records.Synthetic.test_foreign_launch_intent` |
| `w8_records_release_verified` | W8 | i2/entry/records.py:221 | treatment_validity | `i2.tests.entry.test_records.Synthetic.test_prior_end` |
| `w8_records_seal_digest` | W8 | i2/entry/records.py:309 | treatment_validity | `i2.tests.entry.test_records.Synthetic.test_seal_digest` |
| `w8_records_validity` | W8 | i2/entry/records.py:106 | safety_stop | `i2.tests.entry.test_records.Synthetic.test_recomputed_validity` |
| `w8_release_check` | W8 | i2/entry/series.py:96 | safety_stop | `i2.tests.entry.test_series.Release.test_release_check` |
| `w8_release_doc_uncertain` | W8 | i2/entry/release.py:438 | treatment_validity | `i2.tests.entry.test_release.Durable.test_unverifiable_release` |
| `w8_release_offsets` | W8 | i2/entry/timeline.py:58 | safety_stop | `i2.tests.entry.test_release.Offsets.test_offset_cross_check` |
| `w8_reserve_call` | W8 | i2/entry/live.py:228 | safety_stop | `i2.tests.entry.test_supervisor.Bootstrap.test_reservation_before_spawn` |
| `w8_reserved_docs` | W8 | i2/entry/live.py:376 | safety_stop | `i2.tests.entry.test_supervisor.Bootstrap.test_reservation_before_spawn` |
| `w8_reserved_empty` | W8 | i2/entry/live.py:353 | treatment_validity | `i2.tests.entry.test_supervisor.Bootstrap.test_cursor_reserved_directory` |
| `w8_reserved_mkdir` | W8 | i2/entry/live.py:369 | engineering_acceptance | `i2.tests.entry.test_supervisor.Bootstrap.test_cursor_reserved_directory` |
| `w8_result_safe` | W8 | i2/entry/progression.py:87 | safety_stop | `i2.tests.entry.test_progression.Progression.test_result_safety` |
| `w8_retry_ceiling` | W8 | i2/entry/progression.py:36 | treatment_validity | `i2.tests.entry.test_progression.Progression.test_forged_third_retry` |
| `w8_retry_facts` | W8 | i2/entry/progression.py:36 | treatment_validity | `i2.tests.entry.test_progression.Progression.test_no_retry_without_facts` |
| `w8_revoke_post` | W8 | i2/entry/release.py:203 | treatment_validity | `i2.tests.entry.test_release.Release.test_commit_first` |
| `w8_rs_closed_after_release` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:579 | treatment_validity | `release::tests::publication_window_only` |
| `w8_rs_due` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:296 | treatment_validity | `release::tests::observe_release` |
| `w8_rs_observe_deadline` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:500 | treatment_validity | `release::tests::observe_release` |
| `w8_rs_readback_live` | W8 | moq-transport/src/session/wiring/interlock.rs:98 | treatment_validity | `session::wiring::interlock::release_readback` |
| `w8_rs_ready_deadline` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:434 | treatment_validity | `release::tests::ready_window` |
| `w8_rs_release_document` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:475 | treatment_validity | `release::tests::reject_stale_ready` |
| `w8_rs_release_id` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:463 | treatment_validity | `release::tests::reject_release` |
| `w8_rs_release_window` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:465 | treatment_validity | `release::tests::publication_window_only` |
| `w8_rs_watchdog` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:54 | safety_stop | `release::tests::descriptor_absolute` |
| `w8_rs_withheld_identity` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:509 | treatment_validity | `release::tests::withheld_zero_production` |
| `w8_run_final_refusal` | W8 | i2_run.py:66 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8_s3_bind` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:499 | engineering_acceptance | `i2_glue::tests::projected_control_limit` |
| `w8_s3_media` | W8 | i2/entry/live.py:104 | engineering_acceptance | `i2.tests.entry.test_budget.ControlBudget.test_census` |
| `w8_s3_setup` | W8 | i2/entry/live.py:104 | engineering_acceptance | `i2.tests.entry.test_budget.ControlBudget.test_census` |
| `w8_sampler_from_b` | W8 | i2/entry/supervisor.py:715 | safety_stop | `i2.tests.entry.test_supervisor.Attempts.test_clean_entry` |
| `w8_series_cap` | W8 | i2/entry/series.py:234 | safety_stop | `i2.tests.entry.test_series.Series.test_storage_cap` |
| `w8_series_consume` | W8 | i2/entry/series.py:192 | engineering_acceptance | `i2.tests.entry.test_series.Series.test_steps` |
| `w8_series_quota` | W8 | i2/entry/series.py:172 | safety_stop | `i2.tests.entry.test_series.Series.test_capacity` |
| `w8_series_remaining` | W8 | i2/entry/series.py:46 | safety_stop | `i2.tests.entry.test_series.Series.test_remaining` |
| `w8_series_review` | W8 | i2/entry/series.py:166 | engineering_acceptance | `i2.tests.entry.test_gate_observations.BeforeAdmission.test_review_before_capacity` |
| `w8_setup_tries` | W8 | i2/entry/readiness.py:253 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_setup_tries` |
| `w8_spawn_guard_b` | W8 | i2/entry/supervisor.py:130 | treatment_validity | `i2.tests.entry.test_supervisor.Launch.test_spawn_guard` |
| `w8_spawn_record` | W8 | i2/entry/supervisor.py:166 | treatment_validity | `i2.tests.entry.test_supervisor.Attempts.test_clean_entry` |
| `w8_spawn_wait_b` | W8 | i2/entry/supervisor.py:329 | treatment_validity | `i2.tests.entry.test_supervisor.Launch.test_spawn_after_b` |
| `w8_stop_record` | W8 | i2/entry/supervisor.py:703 | safety_stop | `i2.tests.entry.test_supervisor.Attempts.test_safety_stop` |
| `w8_storage_allocated` | W8 | i2/entry/supervisor.py:477 | safety_stop | `i2.tests.entry.test_supervisor.Freshness.test_storage_caps` |
| `w8_storage_loss` | W8 | i2/entry/supervisor.py:608 | safety_stop | `i2.tests.entry.test_supervisor.Freshness.test_storage_caps` |
| `w8_storage_stage_cap` | W8 | i2/entry/supervisor.py:601 | safety_stop | `i2.tests.entry.test_supervisor.Freshness.test_storage_caps` |
| `w8_sub_policy` | W8 | i2/entry/release.py:76 | treatment_validity | `i2.tests.entry.test_release.Release.test_generation_keys` |
| `w8_suite_limit` | W8 | i2/entry/readiness.py:248 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_no_third_and_no_band` |
| `w8_suite_wall` | W8 | i2/entry/readiness.py:427 | safety_stop | `i2.tests.entry.test_readiness.Suites.test_forged_failures_hold` |
| `w8_t0` | W8 | i2/entry/timeline.py:60 | treatment_validity | `i2.tests.entry.test_release.Offsets.test_offsets` |
| `w8_tls_in_try` | W8 | i2/entry/supervisor.py:132 | safety_stop | `i2.tests.entry.test_supervisor.Fds.test_tls_failure_closes_projection` |
| `w8_uncertain_publication` | W8 | i2/entry/release.py:417 | treatment_validity | `i2.tests.entry.test_release.Staging.test_staged_never_withheld` |
| `w8_upload_key` | W8 | i2/entry/release.py:84 | treatment_validity | `i2.tests.entry.test_release.Release.test_generation_keys` |
| `w8_upload_marker` | W8 | i2/entry/supervisor.py:58 | treatment_validity | `i2.tests.entry.test_supervisor.Order.test_dependency_order` |
| `w8_veto_to_guard` | W8 | i2/entry/live.py:397 | safety_stop | `i2.tests.entry.test_supervisor.Bootstrap.test_guard_watches_veto` |
| `w8_veto_watch` | W8 | i2/entry/supervisor.py:726 | safety_stop | `i2.tests.entry.test_supervisor.Guarded.test_veto_stops_attempt` |
| `w8_window_end` | W8 | i2/entry/release.py:253 | treatment_validity | `i2.tests.entry.test_release.Release.test_window_end` |
| `w8_window_start` | W8 | i2/entry/release.py:253 | treatment_validity | `i2.tests.entry.test_release.Release.test_window_inclusive` |
| `w8_withhold_staged` | W8 | i2/entry/release.py:355 | treatment_validity | `i2.tests.entry.test_release.Release.test_exit_after_stage` |
| `w8b_audit_qualified` | W8 | i2/entry/setup.py:314 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_ready_names_handoff` |
| `w8b_comparison_entered` | W8 | i2/entry/progression.py:63 | treatment_validity | `i2.tests.entry.test_records.Comparison.test_entered_only` |
| `w8b_comparison_facts` | W8 | i2/entry/progression.py:65 | treatment_validity | `i2.tests.entry.test_records.Comparison.test_recommend` |
| `w8b_descriptor_slot` | W8 | i2/entry/supervisor.py:73 | treatment_validity | `i2.tests.entry.test_supervisor.Projection.test_rust_descriptor_fields` |
| `w8b_gauge_loss` | W8 | i2/entry/supervisor.py:608 | safety_stop | `i2.tests.entry.test_supervisor.Gauges.test_journals` |
| `w8b_gauge_malformed` | W8 | i2/entry/supervisor.py:447 | safety_stop | `i2.tests.entry.test_supervisor.Gauges.test_journals` |
| `w8b_gauge_markers` | W8 | i2/entry/supervisor.py:433 | safety_stop | `i2.tests.entry.test_supervisor.Gauges.test_journals` |
| `w8b_gauge_over` | W8 | i2/entry/supervisor.py:444 | safety_stop | `i2.tests.entry.test_supervisor.Gauges.test_journals` |
| `w8b_handoff_digest` | W8 | i2/entry/readiness.py:752 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_handoff` |
| `w8b_handoff_required` | W8 | i2/entry/live.py:357 | engineering_acceptance | `i2.tests.entry.test_supervisor.Paths.test_proxy_handoff_required` |
| `w8b_handoff_written` | W8 | i2/entry/supervisor.py:327 | treatment_validity | `i2.tests.entry.test_supervisor.Paths.test_proxy_process` |
| `w8b_px_budget` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:71 | safety_stop | `journal::tests::bounded_emit` |
| `w8b_px_end_count` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:344 | treatment_validity | `release::tests::forward_after_release` |
| `w8b_px_loss_marker` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:94 | safety_stop | `journal::tests::bounded_emit` |
| `w8b_px_profile` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:208 | treatment_validity | `release::tests::handoff_structure` |
| `w8b_px_qualified` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:173 | treatment_validity | `release::tests::handoff_structure` |
| `w8b_px_sequence` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:69 | treatment_validity | `journal::tests::bounded_emit` |
| `w8b_qualified_check` | W8 | i2/entry/release.py:221 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_ready_names_handoff` |
| `w8b_qualified_profile` | W8 | i2/entry/release.py:130 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_profile` |
| `w8b_qualified_value` | W8 | i2/entry/release.py:103 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_golden` |
| `w8b_records_production` | W8 | i2/entry/records.py:223 | treatment_validity | `i2.tests.entry.test_records.Attempted.test_entry_events` |
| `w8b_records_publish` | W8 | i2/entry/records.py:157 | treatment_validity | `i2.tests.entry.test_records.Attempted.test_entry_events` |
| `w8b_records_safety_gate` | W8 | i2/entry/records.py:199 | safety_stop | `i2.tests.entry.test_records.Attempted.test_no_attestation_without_guard_proof` |
| `w8b_records_stamp` | W8 | i2/entry/records.py:62 | safety_stop | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_attestation_digest` |
| `w8b_rs_defect_unsealed` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:167 | treatment_validity | `release::tests::stage_driver` |
| `w8b_rs_due_wait` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:227 | treatment_validity | `release::tests::stage_driver` |
| `w8b_rs_grant_clone` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:291 | treatment_validity | `release::tests::grant_unforgeable` |
| `w8b_rs_grant_fields` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:292 | treatment_validity | `release::tests::grant_unforgeable` |
| `w8b_rs_proxy_grants` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:430 | treatment_validity | `release::tests::forward_after_release` |
| `w8b_rs_refusal_cause` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:187 | treatment_validity | `release::tests::stage_driver` |
| `w8b_rs_withheld_seal` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:187 | treatment_validity | `release::tests::stage_driver` |
| `w8b_run_frozen_absent` | W8 | i2/entry/readiness.py:794 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_frozen_inventory` |
| `w8b_run_frozen_inputs` | W8 | i2/entry/readiness.py:796 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_frozen_inventory` |
| `w8b_run_ladder_action` | W8 | i2_run.py:59 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_injected_dispatch` |
| `w8b_runner_evidence` | W8 | i2/entry/runner.py:243 | treatment_validity | `i2.tests.entry.test_authority.Dispatch.test_dispatch` |
| `w8b_runner_handoff_first` | W8 | i2/entry/runner.py:213 | treatment_validity | `i2.tests.entry.test_authority.Dispatch.test_proxy_row_with_handoff` |
| `w8b_runner_pending` | W8 | i2/entry/runner.py:110 | engineering_acceptance | `i2.tests.entry.test_authority.Dispatch.test_dispatch` |
| `w8b_suite_pending` | W8 | i2/entry/readiness.py:245 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_pending_grants_no_retry` |
| `w8b_suite_previous` | W8 | i2/entry/readiness.py:667 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_failed_first_then_retry` |
| `w8b_suite_reaped` | W8 | i2/entry/readiness.py:700 | safety_stop | `i2.tests.entry.test_readiness.Suites.test_unreaped_child` |
| `w8b_suite_stages` | W8 | i2/entry/readiness.py:566 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_overrun_recorded` |
| `w8b_suite_veto` | W8 | i2/entry/readiness.py:701 | safety_stop | `i2.tests.entry.test_readiness.Suites.test_veto_during_suite` |
| `w8b_tls_close` | W8 | i2/entry/live.py:62 | safety_stop | `i2.tests.entry.test_supervisor.Tls.test_material` |
| `w8b_tls_default` | W8 | i2/entry/live.py:377 | engineering_acceptance | `i2.tests.entry.test_supervisor.Attempts.test_clean_entry` |
| `w8bp_ack_at` | W8 | i2/entry/release.py:61 | safety_stop | `i2.tests.entry.test_budget.Extension.test_acknowledgement_fields` |
| `w8bp_ack_canonical` | W8 | i2/entry/release.py:59 | safety_stop | `i2.tests.entry.test_budget.Extension.test_acknowledgement_fields` |
| `w8bp_ack_fields` | W8 | i2/entry/release.py:60 | safety_stop | `i2.tests.entry.test_budget.Extension.test_acknowledgement_fields` |
| `w8bp_ack_keys` | W8 | i2/entry/release.py:59 | safety_stop | `i2.tests.entry.test_budget.Extension.test_acknowledgement_fields` |
| `w8bp_ack_require` | W8 | i2/entry/release.py:64 | safety_stop | `i2.tests.entry.test_budget.Extension.test_mismatched_acknowledgement` |
| `w8bp_admit_avail` | W8 | i2/entry/live.py:215 | safety_stop | `i2.tests.entry.test_budget.Shares.test_admit_conditions` |
| `w8bp_admit_media_floor` | W8 | i2/entry/live.py:219 | safety_stop | `i2.tests.entry.test_budget.Shares.test_admit_conditions` |
| `w8bp_admit_min_budget` | W8 | i2/entry/live.py:216 | safety_stop | `i2.tests.entry.test_budget.Shares.test_admit_conditions` |
| `w8bp_admit_setup_total` | W8 | i2/entry/live.py:215 | safety_stop | `i2.tests.entry.test_budget.Shares.test_admit_conditions` |
| `w8bp_archive_projections` | W8 | i2/entry/live.py:152 | safety_stop | `i2.tests.entry.test_budget.Shares.test_archive_bound` |
| `w8bp_archive_widest` | W8 | i2/entry/live.py:150 | safety_stop | `i2.tests.entry.test_budget.Shares.test_archive_bound` |
| `w8bp_atomic_mode` | W8 | i2/entry/release.py:37 | engineering_acceptance | `i2.tests.entry.test_budget.Extension.test_atomic` |
| `w8bp_atomic_noreplace` | W8 | i2/entry/release.py:42 | safety_stop | `i2.tests.entry.test_budget.Extension.test_atomic` |
| `w8bp_audit_ack_ledger` | W8 | i2/entry/setup.py:113 | safety_stop | `i2.tests.entry.test_budget.Audit.test_other_ledger` |
| `w8bp_audit_ack_time` | W8 | i2/entry/setup.py:116 | safety_stop | `i2.tests.entry.test_budget.Audit.test_acknowledged_after_release` |
| `w8bp_audit_archive` | W8 | i2/entry/live.py:413 | safety_stop | `i2.tests.entry.test_budget.Retained.test_oversized_preparation_refused_before_spawn` |
| `w8bp_audit_archive_files` | W8 | i2/entry/setup.py:156 | safety_stop | `i2.tests.entry.test_budget.Archive.test_archived_checks` |
| `w8bp_audit_archive_status` | W8 | i2/entry/setup.py:143 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_refused_archive` |
| `w8bp_audit_call` | W8 | i2/entry/setup.py:236 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8bp_audit_cause` | W8 | i2/entry/setup.py:235 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_withheld_extension_recorded` |
| `w8bp_audit_ext_size` | W8 | i2/entry/setup.py:112 | safety_stop | `i2.tests.entry.test_budget.Audit.test_other_size` |
| `w8bp_audit_reserved` | W8 | i2/entry/setup.py:100 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_missing_reservation` |
| `w8bp_audit_unneeded` | W8 | i2/entry/setup.py:129 | safety_stop | `i2.tests.entry.test_budget.Audit.test_unneeded_extension` |
| `w8bp_check_require` | W8 | i2/entry/readiness.py:804 | safety_stop | `i2.tests.entry.test_budget.Gate.test_over_half` |
| `w8bp_commit_extend` | W8 | i2/entry/release.py:249 | safety_stop | `i2.tests.entry.test_budget.Commit.test_order` |
| `w8bp_commit_recheck` | W8 | i2/entry/release.py:256 | safety_stop | `i2.tests.entry.test_budget.Commit.test_recheck_before_staging` |
| `w8bp_decision_kept` | W8 | i2/entry/readiness.py:165 | safety_stop | `i2.tests.entry.test_budget.Gate.test_over_half` |
| `w8bp_decision_order` | W8 | i2/entry/readiness.py:379 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_snapshot` |
| `w8bp_decision_spend` | W8 | i2/entry/readiness.py:781 | safety_stop | `i2.tests.entry.test_action_vectors.Actions.test_storage_decision` |
| `w8bp_extend_atomic` | W8 | i2/entry/release.py:306 | safety_stop | `i2.tests.entry.test_budget.Extension.test_charged_written_acknowledged` |
| `w8bp_extend_charge` | W8 | i2/entry/release.py:303 | safety_stop | `i2.tests.entry.test_budget.Extension.test_charged_written_acknowledged` |
| `w8bp_extend_deadline` | W8 | i2/entry/release.py:293 | safety_stop | `i2.tests.entry.test_budget.Extension.test_missing_acknowledgement` |
| `w8bp_extend_late_start` | W8 | i2/entry/release.py:302 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8bp_extend_ledger` | W8 | i2/entry/release.py:304 | safety_stop | `i2.tests.entry.test_budget.Extension.test_charged_written_acknowledged` |
| `w8bp_extend_raise` | W8 | i2/entry/release.py:327 | safety_stop | `i2.tests.entry.test_budget.Extension.test_missing_acknowledgement` |
| `w8bp_extend_withheld_row` | W8 | i2/entry/release.py:326 | safety_stop | `i2.tests.entry.test_budget.Extension.test_missing_acknowledgement` |
| `w8bp_extended_row` | W8 | i2/entry/release.py:329 | engineering_acceptance | `i2.tests.entry.test_budget.Extension.test_charged_written_acknowledged` |
| `w8bp_gauge_vanished` | W8 | i2/entry/supervisor.py:475 | safety_stop | `i2.tests.entry.test_budget.GaugeRace.test_vanished_file` |
| `w8bp_launcher_extend` | W8 | i2/entry/supervisor.py:339 | safety_stop | `i2.tests.entry.test_budget.Sequence.test_lifecycle` |
| `w8bp_media_archive` | W8 | i2/entry/live.py:191 | engineering_acceptance | `i2.tests.entry.test_budget.Shares.test_media_share` |
| `w8bp_media_avail` | W8 | i2/entry/live.py:195 | safety_stop | `i2.tests.entry.test_budget.Shares.test_media_share` |
| `w8bp_media_ledger` | W8 | i2/entry/live.py:191 | safety_stop | `i2.tests.entry.test_budget.Shares.test_media_share` |
| `w8bp_media_share` | W8 | i2/entry/live.py:201 | engineering_acceptance | `i2.tests.entry.test_budget.Shares.test_media_share` |
| `w8bp_open_decision` | W8 | i2/entry/readiness.py:395 | engineering_acceptance | `i2.tests.entry.test_budget.Gate.test_over_half` |
| `w8bp_open_over` | W8 | i2/entry/readiness.py:406 | safety_stop | `i2.tests.entry.test_budget.Gate.test_over_half` |
| `w8bp_open_unchecked` | W8 | i2/entry/readiness.py:404 | safety_stop | `i2.tests.entry.test_budget.Gate.test_unchecked` |
| `w8bp_recheck_digest` | W8 | i2/entry/release.py:349 | safety_stop | `i2.tests.entry.test_budget.Extension.test_recheck` |
| `w8bp_recheck_presence` | W8 | i2/entry/release.py:349 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8bp_recompute_docs` | W8 | i2/entry/live.py:253 | safety_stop | `i2.tests.entry.test_budget.Retained.test_recompute_documents` |
| `w8bp_record_hold` | W8 | i2/entry/readiness.py:365 | safety_stop | `i2.tests.entry.test_budget.RowStorage.test_unread_usage_holds` |
| `w8bp_record_keys` | W8 | i2/entry/readiness.py:368 | engineering_acceptance | `i2.tests.entry.test_budget.Usage.test_record_shape` |
| `w8bp_record_other_rows` | W8 | i2/entry/readiness.py:362 | engineering_acceptance | `i2.tests.entry.test_budget.Usage.test_record_shape` |
| `w8bp_record_required` | W8 | i2/entry/readiness.py:365 | safety_stop | `i2.tests.entry.test_budget.Usage.test_record_shape` |
| `w8bp_record_role_flag` | W8 | i2/entry/readiness.py:373 | safety_stop | `i2.tests.entry.test_budget.Usage.test_record_shape` |
| `w8bp_record_roleset` | W8 | i2/entry/readiness.py:370 | safety_stop | `i2.tests.entry.test_budget.Usage.test_record_shape` |
| `w8bp_record_row_flag` | W8 | i2/entry/readiness.py:374 | safety_stop | `i2.tests.entry.test_budget.Usage.test_record_shape` |
| `w8bp_recorded_cause` | W8 | i2/entry/supervisor.py:347 | safety_stop | `i2.tests.entry.test_budget.Sequence.test_missing_acknowledgement_withholds` |
| `w8bp_reserved_media` | W8 | i2/entry/live.py:236 | safety_stop | `i2.tests.entry.test_budget.Shares.test_reserved_documents` |
| `w8bp_retain_after` | W8 | i2/entry/live.py:410 | safety_stop | `i2.tests.entry.test_budget.Retained.test_retained_after_exit` |
| `w8bp_retain_bound` | W8 | i2/entry/live.py:306 | safety_stop | `i2.tests.entry.test_budget.Archive.test_bound_refuses` |
| `w8bp_retain_charge` | W8 | i2/entry/live.py:310 | safety_stop | `i2.tests.entry.test_budget.Archive.test_retained` |
| `w8bp_retain_record` | W8 | i2/entry/live.py:317 | safety_stop | `i2.tests.entry.test_budget.Archive.test_unprepared` |
| `w8bp_retain_refused` | W8 | i2/entry/live.py:320 | safety_stop | `i2.tests.entry.test_budget.Archive.test_record_charge_refused` |
| `w8bp_retain_unprepared` | W8 | i2/entry/live.py:408 | safety_stop | `i2.tests.entry.test_budget.Retained.test_unprepared_recorded` |
| `w8bp_runner_bindings` | W8 | i2/entry/runner.py:200 | safety_stop | `i2.tests.entry.test_budget.RunnerBindings.test_unusable_bindings_refuse` |
| `w8bp_runner_hold` | W8 | i2/entry/runner.py:237 | safety_stop | `i2.tests.entry.test_action_vectors.Actions.test_unread_usage` |
| `w8bp_runner_roleset` | W8 | i2/entry/runner.py:179 | safety_stop | `i2.tests.entry.test_budget.Usage.test_storage_usage` |
| `w8bp_runner_rows` | W8 | i2/entry/runner.py:165 | engineering_acceptance | `i2.tests.entry.test_budget.Usage.test_storage_usage` |
| `w8bp_runner_unread` | W8 | i2/entry/runner.py:182 | safety_stop | `i2.tests.entry.test_budget.Usage.test_storage_usage` |
| `w8bp_runner_usage` | W8 | i2/entry/runner.py:170 | safety_stop | `i2.tests.entry.test_budget.RowStorage.test_row_nine_records_usage` |
| `w8bp_series_gate` | W8 | i2/entry/series.py:162 | safety_stop | `i2.tests.entry.test_budget.Gate.test_series_refuses_before_spend` |
| `w8bp_setup_archive` | W8 | i2/entry/live.py:192 | safety_stop | `i2.tests.entry.test_budget.Shares.test_setup_share` |
| `w8bp_setup_avail` | W8 | i2/entry/live.py:196 | safety_stop | `i2.tests.entry.test_budget.Shares.test_setup_share` |
| `w8bp_setup_census` | W8 | i2/entry/live.py:90 | engineering_acceptance | `i2.tests.entry.test_budget.Shares.test_setup_rows` |
| `w8bp_setup_horizon` | W8 | i2/entry/live.py:136 | engineering_acceptance | `i2.tests.entry.test_budget.Shares.test_setup_rows` |
| `w8bp_setup_samples` | W8 | i2/entry/live.py:92 | engineering_acceptance | `i2.tests.entry.test_budget.Shares.test_setup_rows` |
| `w8bp_setup_share` | W8 | i2/entry/live.py:202 | engineering_acceptance | `i2.tests.entry.test_budget.Shares.test_setup_share` |
| `w8bp_usage_allocated` | W8 | i2/entry/ledger.py:279 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8bp_usage_flag` | W8 | i2/entry/readiness.py:337 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_half` |
| `w8bp_usage_share` | W8 | i2/entry/readiness.py:336 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_native_share` |
| `w8bp_validate_storage` | W8 | i2/entry/readiness.py:437 | safety_stop | `i2.tests.entry.test_budget.Usage.test_ledger_requires_record` |
| `w8bp_work_bound` | W8 | i2/entry/live.py:385 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_output_overrun` |
| `w8bp_work_reserved` | W8 | i2/entry/live.py:390 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_reserved_work` |
| `w8bud_ack_flag` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:417 | treatment_validity | `release::tests::extension_superseded_during_apply` |
| `w8bud_ack_noreplace` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:356 | safety_stop | `release::tests::extension_refusals` |
| `w8bud_ack_size` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:415 | safety_stop | `release::tests::extension_refusals` |
| `w8bud_after_publication` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:393 | treatment_validity | `release::tests::extension_before_application` |
| `w8bud_applied_once` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:390 | safety_stop | `release::tests::extension_refusals` |
| `w8bud_apply` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:410 | safety_stop | `release::tests::extension_refusals` |
| `w8bud_bind_native` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:526 | treatment_validity | `i2_glue::tests::native_reservation_document` |
| `w8bud_canonical` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:395 | safety_stop | `release::tests::extension_refusals` |
| `w8bud_defect_unsealed` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:217 | treatment_validity | `release::tests::mismatched_extension_defect` |
| `w8bud_extend_charged` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:409 | safety_stop | `i2_glue::tests::writer_budget_then_extension` |
| `w8bud_fields` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:399 | safety_stop | `release::tests::extension_refusals` |
| `w8bud_from` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:402 | safety_stop | `release::tests::extension_refusals` |
| `w8bud_gate` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:542 | treatment_validity | `release::tests::release_without_extension_faults` |
| `w8bud_ledger` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:404 | safety_stop | `release::tests::extension_refusals` |
| `w8bud_loop_defect` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:217 | treatment_validity | `release::tests::mismatched_extension_defect` |
| `w8bud_loop_skip` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:217 | treatment_validity | `release::tests::extension_acknowledged_then_produced` |
| `w8bud_media_below` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:396 | safety_stop | `i2_glue::tests::native_reservation_document` |
| `w8bud_media_default` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:395 | safety_stop | `i2_glue::tests::native_reservation_document` |
| `w8bud_media_integer` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:395 | safety_stop | `i2_glue::tests::native_reservation_document` |
| `w8bud_native_bound` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:199 | treatment_validity | `release::tests::release_without_extension_faults` |
| `w8bud_poll_nowait` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:372 | treatment_validity | `release::tests::extension_acknowledged_then_produced` |
| `w8bud_reserved_run` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:393 | safety_stop | `i2_glue::tests::native_reservation_document` |
| `w8bud_role` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:400 | safety_stop | `release::tests::extension_refusals` |
| `w8bud_run` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:401 | safety_stop | `release::tests::extension_refusals` |
| `w8bud_to` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:403 | safety_stop | `release::tests::extension_refusals` |
| `w8bud_unneeded` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:394 | safety_stop | `release::tests::extension_refusals` |
| `w8bud_wired_extend` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:681 | safety_stop | `i2_glue::tests::extension_glue_sequence` |
| `w8bud_wired_native` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:678 | treatment_validity | `i2_glue::tests::extension_glue_sequence` |
| `w8c_adopt_frozen` | W8 | i2/entry/readiness.py:763 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_adoption` |
| `w8c_adopt_order` | W8 | i2/entry/readiness.py:762 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_adoption` |
| `w8c_adopted_frozen` | W8 | i2/entry/readiness.py:814 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_adoption` |
| `w8c_adopted_gate` | W8 | i2/entry/readiness.py:813 | engineering_acceptance | `i2.tests.entry.test_readiness.Adoption.test_veto_after_adoption` |
| `w8c_begin_refused` | W8 | i2/entry/runner.py:190 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_begin_refusal` |
| `w8c_boot_directory` | W8 | i2/entry/live.py:367 | treatment_validity | `i2.tests.entry.test_supervisor.Bootstrap.test_bootstrap_names_the_start` |
| `w8c_boot_permission_run` | W8 | i2/entry/authority.py:178 | treatment_validity | `i2.tests.entry.test_supervisor.Bootstrap.test_bootstrap_names_the_start` |
| `w8c_boot_reserved` | W8 | i2/entry/authority.py:180 | treatment_validity | `i2.tests.entry.test_supervisor.Bootstrap.test_bootstrap_names_the_start` |
| `w8c_boot_run` | W8 | i2/entry/authority.py:170 | treatment_validity | `i2.tests.entry.test_supervisor.Bootstrap.test_bootstrap_names_the_start` |
| `w8c_boot_started` | W8 | i2/entry/authority.py:209 | treatment_validity | `i2.tests.entry.test_supervisor.Bootstrap.test_bootstrap_names_the_start` |
| `w8c_bounded_kill` | W8 | i2/entry/readiness.py:883 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_deadline` |
| `w8c_bounded_use` | W8 | i2/entry/readiness.py:690 | safety_stop | `i2.tests.entry.test_readiness.Transitions.test_stage_process` |
| `w8c_classify_audit` | W8 | i2/entry/runner.py:103 | treatment_validity | `i2.tests.entry.test_authority.Dispatch.test_classify_holds` |
| `w8c_classify_guard` | W8 | i2/entry/runner.py:103 | safety_stop | `i2.tests.entry.test_authority.Dispatch.test_classify_holds` |
| `w8c_common_readiness` | W8 | i2/entry/series.py:76 | safety_stop | `i2.tests.entry.test_series.Series.test_attempt_scoped_not_common` |
| `w8c_common_udp` | W8 | i2/entry/series.py:77 | safety_stop | `i2.tests.entry.test_series.Series.test_attempt_scoped_not_common` |
| `w8c_connections` | W8 | i2/entry/readiness.py:177 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_full_order` |
| `w8c_drain_call` | W8 | i2/entry/supervisor.py:273 | treatment_validity | `i2.tests.entry.test_launcher_vectors.Launch.test_drain` |
| `w8c_drain_hurry` | W8 | i2/entry/supervisor.py:273 | safety_stop | `i2.tests.entry.test_supervisor.Drain.test_hurried_stop_never_drains` |
| `w8c_drain_proxy` | W8 | i2/entry/supervisor.py:231 | treatment_validity | `i2.tests.entry.test_supervisor.Drain.test_quiescent_waits_for_proxy` |
| `w8c_drain_quiet` | W8 | i2/entry/supervisor.py:233 | treatment_validity | `i2.tests.entry.test_supervisor.Drain.test_quiescent_waits_for_proxy` |
| `w8c_drain_row` | W8 | i2/entry/supervisor.py:248 | engineering_acceptance | `i2.tests.entry.test_supervisor.Drain.test_lifecycle` |
| `w8c_evidence_hex` | W8 | i2/entry/readiness.py:419 | treatment_validity | `i2.tests.entry.test_readiness.Ladder.test_unearned_records` |
| `w8c_export_recorded` | W8 | i2/entry/runner.py:249 | treatment_validity | `i2.tests.entry.test_authority.Dispatch.test_export_gap_keeps_entry` |
| `w8c_freeze_design` | W8 | i2/entry/freeze.py:121 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_generate_verify` |
| `w8c_freeze_dirty` | W8 | i2/entry/freeze.py:61 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_incomplete` |
| `w8c_freeze_executables` | W8 | i2/entry/freeze.py:100 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_incomplete` |
| `w8c_freeze_features` | W8 | i2/entry/freeze.py:93 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_features_canonical` |
| `w8c_freeze_git` | W8 | i2/entry/freeze.py:110 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_incomplete` |
| `w8c_freeze_inside_prep` | W8 | i2/entry/freeze.py:97 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_rejects_inside` |
| `w8c_freeze_interpreter` | W8 | i2/entry/freeze.py:122 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_generate_verify` |
| `w8c_freeze_no_delete` | W8 | i2/entry/freeze.py:146 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_verify_keeps_existing_files` |
| `w8c_freeze_preparations` | W8 | i2/entry/freeze.py:101 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_incomplete` |
| `w8c_freeze_sorted` | W8 | i2/entry/freeze.py:120 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_features_canonical` |
| `w8c_freeze_sub_lock` | W8 | i2/entry/freeze.py:102 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_incomplete` |
| `w8c_freeze_toolchain` | W8 | i2/entry/freeze.py:103 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_incomplete` |
| `w8c_freeze_top` | W8 | i2/entry/freeze.py:80 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_incomplete` |
| `w8c_freeze_untracked` | W8 | i2/entry/freeze.py:107 | engineering_acceptance | `i2.tests.entry.test_freeze.Freeze.test_incomplete` |
| `w8c_fresh_run` | W8 | i2/entry/readiness.py:280 | treatment_validity | `i2.tests.entry.test_readiness.Ladder.test_retry_keeps_inputs` |
| `w8c_grace` | W8 | i2/entry/supervisor.py:37 | safety_stop | `i2.tests.entry.test_supervisor.Teardown.test_grace_covers_teardown` |
| `w8c_guard_clean` | W8 | i2/entry/runner.py:92 | safety_stop | `i2.tests.entry.test_authority.Dispatch.test_classify_holds` |
| `w8c_guard_fault` | W8 | i2/entry/runner.py:94 | safety_stop | `i2.tests.entry.test_authority.Dispatch.test_classify_holds` |
| `w8c_guard_reaped` | W8 | i2/entry/runner.py:93 | safety_stop | `i2.tests.entry.test_authority.Dispatch.test_classify_holds` |
| `w8c_guard_reason` | W8 | i2/entry/runner.py:93 | safety_stop | `i2.tests.entry.test_authority.Dispatch.test_classify_holds` |
| `w8c_guard_sampler` | W8 | i2/entry/runner.py:92 | safety_stop | `i2.tests.entry.test_authority.Dispatch.test_classify_holds` |
| `w8c_guard_stop` | W8 | i2/entry/runner.py:93 | safety_stop | `i2.tests.entry.test_authority.Dispatch.test_classify_holds` |
| `w8c_handoff_gate` | W8 | i2/entry/readiness.py:242 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_pass_needs_handoff` |
| `w8c_interlock_shape` | W8 | i2/entry/release.py:162 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_full_structure` |
| `w8c_leftovers` | W8 | i2/entry/readiness.py:710 | safety_stop | `i2.tests.entry.test_readiness.Suites.test_unreaped_child` |
| `w8c_media_proxy` | W8 | i2/entry/progression.py:76 | treatment_validity | `i2.tests.entry.test_boundaries.Evidence.test_elapsed` |
| `w8c_media_status` | W8 | i2/entry/readiness.py:451 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_unearned_records` |
| `w8c_media_through` | W8 | i2/entry/progression.py:74 | treatment_validity | `i2.tests.entry.test_progression.Progression.test_media_us_unknown` |
| `w8c_media_unknown` | W8 | i2/entry/progression.py:74 | treatment_validity | `i2.tests.entry.test_boundaries.Evidence.test_elapsed` |
| `w8c_offline_pending` | W8 | i2/entry/readiness.py:297 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_unearned_records` |
| `w8c_overrun_fail` | W8 | i2/entry/readiness.py:716 | safety_stop | `i2.tests.entry.test_readiness.Suites.test_overrun_after_signed_pass` |
| `w8c_pass_safe` | W8 | i2/entry/readiness.py:431 | safety_stop | `i2.tests.entry.test_readiness.Suites.test_pass_needs_handoff` |
| `w8c_pass_signed` | W8 | i2/entry/readiness.py:431 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_pass_needs_handoff` |
| `w8c_pass_stages` | W8 | i2/entry/readiness.py:432 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_pass_needs_handoff` |
| `w8c_pending_entry` | W8 | i2/entry/readiness.py:448 | treatment_validity | `i2.tests.entry.test_readiness.Ladder.test_unearned_records` |
| `w8c_pending_items` | W8 | i2/entry/readiness.py:448 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_unearned_records` |
| `w8c_preflight` | W8 | i2/entry/readiness.py:662 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_preflight_before_spend` |
| `w8c_prespend_admit` | W8 | i2/entry/runner.py:150 | safety_stop | `i2.tests.entry.test_authority.Dispatch.test_budget_refused_before_spend` |
| `w8c_prespend_quota` | W8 | i2/entry/runner.py:147 | safety_stop | `i2.tests.entry.test_authority.Dispatch.test_capacity_refused_before_spend` |
| `w8c_refusal_record` | W8 | i2/entry/runner.py:154 | engineering_acceptance | `i2.tests.entry.test_authority.Dispatch.test_budget_refused_before_spend` |
| `w8c_refused_prefix` | W8 | i2/entry/readiness.py:154 | engineering_acceptance | `i2.tests.entry.test_readiness.Adoption.test_refusal_names_the_permitted_start` |
| `w8c_replay_kind` | W8 | i2/entry/readiness.py:167 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_replay_rejects_illegal_history` |
| `w8c_replay_order` | W8 | i2/entry/readiness.py:122 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_replay_rejects_illegal_history` |
| `w8c_reservations_match` | W8 | i2/entry/live.py:330 | safety_stop | `i2.tests.entry.test_supervisor.Bootstrap.test_reservations_must_match` |
| `w8c_reservations_roles` | W8 | i2/entry/live.py:329 | safety_stop | `i2.tests.entry.test_supervisor.Bootstrap.test_reservations_must_match` |
| `w8c_reservations_used` | W8 | i2/entry/live.py:365 | safety_stop | `i2.tests.entry.test_supervisor.Bootstrap.test_reservations_must_match` |
| `w8c_reserve_once` | W8 | i2/entry/live.py:368 | safety_stop | `i2.tests.entry.test_supervisor.Bootstrap.test_reservations_must_match` |
| `w8c_result_clean` | W8 | i2/entry/progression.py:88 | safety_stop | `i2.tests.entry.test_progression.Progression.test_result_needs_clean_guard` |
| `w8c_result_run` | W8 | i2/entry/readiness.py:413 | treatment_validity | `i2.tests.entry.test_readiness.Ladder.test_unearned_records` |
| `w8c_retry_inputs` | W8 | i2/entry/readiness.py:283 | treatment_validity | `i2.tests.entry.test_gate_observations.BeforeAdmission.test_retry_prefix` |
| `w8c_retry_proved` | W8 | i2/entry/readiness.py:444 | treatment_validity | `i2.tests.entry.test_readiness.Ladder.test_unearned_records` |
| `w8c_review_action` | W8 | i2/entry/readiness.py:581 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_action_scope` |
| `w8c_review_attempt` | W8 | i2/entry/readiness.py:622 | treatment_validity | `i2.tests.entry.test_gate_observations.BeforeAdmission.test_wrong_review` |
| `w8c_review_fault` | W8 | i2/entry/readiness.py:637 | treatment_validity | `i2.tests.entry.test_readiness.Ladder.test_media_review_fault_holds` |
| `w8c_review_inputs` | W8 | i2/entry/readiness.py:614 | treatment_validity | `i2.tests.entry.test_gate_observations.BeforeAdmission.test_wrong_review` |
| `w8c_review_next` | W8 | i2/entry/readiness.py:257 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_media_review_moves_on` |
| `w8c_review_pass_next` | W8 | i2/entry/readiness.py:260 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_media_review_moves_on` |
| `w8c_review_row12` | W8 | i2/entry/readiness.py:634 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_concurrent_pending_finishes_collection` |
| `w8c_review_seal` | W8 | i2/entry/runner.py:309 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_review_dispatch` |
| `w8c_run_frozen_final` | W8 | i2/entry/deployment.py:135 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8c_run_refused` | W8 | i2_run.py:81 | engineering_acceptance | `i2.tests.entry.test_authority.Dispatch.test_budget_refused_before_spend` |
| `w8c_runner_facts` | W8 | i2/entry/runner.py:242 | treatment_validity | `i2.tests.entry.test_authority.Dispatch.test_dispatch` |
| `w8c_runner_precheck` | W8 | i2/entry/runner.py:223 | safety_stop | `i2.tests.entry.test_authority.Dispatch.test_dispatch` |
| `w8c_runner_reservations` | W8 | i2/entry/runner.py:226 | safety_stop | `i2.tests.entry.test_authority.Dispatch.test_dispatch` |
| `w8c_runner_review` | W8 | i2/entry/runner.py:327 | engineering_acceptance | `i2.tests.entry.test_persistence_vectors.Durability.test_review_dispatch` |
| `w8c_runner_verify` | W8 | i2/entry/runner.py:77 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_injected_dispatch` |
| `w8c_series_admit` | W8 | i2/entry/series.py:173 | safety_stop | `i2.tests.entry.test_series.Series.test_budget_refused_before_spend` |
| `w8c_series_adopted` | W8 | i2/entry/series.py:159 | engineering_acceptance | `i2.tests.entry.test_persistence_vectors.Durability.test_allocation_drift` |
| `w8c_series_identity` | W8 | i2/entry/readiness.py:472 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_ladder_needs_series` |
| `w8c_series_inputs` | W8 | i2/entry/series.py:160 | treatment_validity | `i2.tests.entry.test_series.Series.test_inputs_are_adopted` |
| `w8c_series_reserved` | W8 | i2/entry/series.py:117 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_reserved_adapter` |
| `w8c_series_root` | W8 | i2/entry/readiness.py:90 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_ladder_needs_series` |
| `w8c_series_unclamped` | W8 | i2/entry/series.py:171 | safety_stop | `i2.tests.entry.test_series.Series.test_common_not_clamped` |
| `w8c_series_w5` | W8 | i2/entry/series.py:218 | treatment_validity | `i2.tests.entry.test_series.Series.test_runner_binds_w5` |
| `w8c_settle_carry` | W8 | i2/entry/readiness.py:417 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_unearned_records` |
| `w8c_shape_binding` | W8 | i2/entry/release.py:123 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_full_structure` |
| `w8c_shape_evidence` | W8 | i2/entry/release.py:128 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_full_structure` |
| `w8c_shape_keys` | W8 | i2/entry/release.py:120 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_full_structure` |
| `w8c_shape_protocol` | W8 | i2/entry/release.py:128 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_full_structure` |
| `w8c_shape_review` | W8 | i2/entry/release.py:122 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_full_structure` |
| `w8c_shape_stage` | W8 | i2/entry/release.py:127 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_full_structure` |
| `w8c_shape_try` | W8 | i2/entry/release.py:129 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_full_structure` |
| `w8c_stage_prefix` | W8 | i2/entry/readiness.py:422 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_no_third_and_no_band` |
| `w8c_subreaper` | W8 | i2/entry/readiness.py:685 | safety_stop | `i2.tests.entry.test_readiness.Suites.test_unreaped_child` |
| `w8c_suite_retry_overrun` | W8 | i2/entry/readiness.py:249 | safety_stop | `i2.tests.entry.test_readiness.Suites.test_forged_failures_hold` |
| `w8c_suite_retry_safe` | W8 | i2/entry/readiness.py:249 | safety_stop | `i2.tests.entry.test_readiness.Suites.test_forged_failures_hold` |
| `w8c_suite_retry_signed` | W8 | i2/entry/readiness.py:248 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_forged_failures_hold` |
| `w8c_tries_left` | W8 | i2/entry/series.py:55 | engineering_acceptance | `i2.tests.entry.test_series.Series.test_tries_left` |
| `w8c_tries_stopped` | W8 | i2/entry/series.py:53 | engineering_acceptance | `i2.tests.entry.test_series.Series.test_tries_left` |
| `w8c_udp_cap` | W8 | i2/entry/runner.py:273 | safety_stop | `i2.tests.entry.test_authority.Dispatch.test_udp_suite_cap` |
| `w8c_udp_quota` | W8 | i2/entry/runner.py:276 | safety_stop | `i2.tests.entry.test_authority.Dispatch.test_udp_safety_binding` |
| `w8c_unreserved` | W8 | i2/entry/readiness.py:565 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_unreserved` |
| `w8close_a22_completion` | W8 | i2/link/suite.py:323 | safety_stop | `i2.tests.entry.test_final_writes.Settlement.test_completion` |
| `w8close_a22_facts` | W8 | i2/entry/records.py:277 | safety_stop | `i2.tests.entry.test_final_writes.FinalRecords.test_facts` |
| `w8close_a22_facts_order` | W8 | i2/entry/records.py:277 | safety_stop | `i2.tests.entry.test_final_writes.FinalRecords.test_facts` |
| `w8close_a22_guard` | W8 | i2/entry/supervisor.py:780 | safety_stop | `i2.tests.entry.test_final_writes.FinalRecords.test_guard_end` |
| `w8close_a22_guard_length` | W8 | i2/entry/supervisor.py:780 | safety_stop | `i2.tests.entry.test_final_writes.FinalRecords.test_guard_large` |
| `w8close_a22_guard_order` | W8 | i2/entry/supervisor.py:780 | safety_stop | `i2.tests.entry.test_final_writes.FinalRecords.test_guard_end` |
| `w8close_a22_guard_scope` | W8 | i2/entry/supervisor.py:780 | safety_stop | `i2.tests.entry.test_final_writes.FinalRecords.test_guard_category` |
| `w8close_a22_observed` | W8 | i2/link/suite.py:326 | safety_stop | `i2.tests.entry.test_final_writes.Settlement.test_observed` |
| `w8close_a22_outcome` | W8 | i2/link/suite.py:318 | safety_stop | `i2.tests.entry.test_final_writes.Settlement.test_outcome` |
| `w8close_a22_udp_length` | W8 | i2/link/suite.py:315 | safety_stop | `i2.tests.entry.test_final_writes.Settlement.test_large_outcome` |
| `w8close_a22_udp_order` | W8 | i2/link/suite.py:315 | safety_stop | `i2.tests.entry.test_final_writes.Settlement.test_outcome` |
| `w8close_a22_udp_scope` | W8 | i2/link/suite.py:315 | safety_stop | `i2.tests.entry.test_final_writes.Settlement.test_full_suite` |
| `w8close_a23_alias` | W8 | i2/entry/history.py:95 | safety_stop | `i2.tests.entry.test_suite_recovery.Recovery.test_alias` |
| `w8close_a23_budget` | W8 | i2/entry/runner.py:127 | safety_stop | `i2.tests.entry.test_suite_recovery.Recovery.test_begin_only` |
| `w8close_a23_callback` | W8 | i2/entry/readiness.py:564 | safety_stop | `i2.tests.entry.test_suite_recovery.Recovery.test_caught_between_mkdir_and_callback` |
| `w8close_a23_dir` | W8 | i2/entry/history.py:95 | safety_stop | `i2.tests.entry.test_suite_recovery.Recovery.test_non_directory` |
| `w8close_a23_intent` | W8 | i2/entry/readiness.py:174 | safety_stop | `i2.tests.entry.test_suite_recovery.Recovery.test_begin_only` |
| `w8close_a23_open` | W8 | i2/entry/history.py:93 | safety_stop | `i2.tests.entry.test_suite_recovery.Recovery.test_mkdir` |
| `w8close_a23_open_budget` | W8 | i2/entry/runner.py:127 | safety_stop | `i2.tests.entry.test_suite_recovery.Recovery.test_mkdir` |
| `w8close_a23_order` | W8 | i2/entry/runner.py:123 | safety_stop | `i2.tests.entry.test_suite_recovery.Recovery.test_failed_before_mkdir` |
| `w8close_a23_report` | W8 | i2/entry/readiness.py:174 | safety_stop | `i2.tests.entry.test_suite_recovery.Recovery.test_mkdir` |
| `w8close_a23_result` | W8 | i2/entry/readiness.py:564 | safety_stop | `i2.tests.entry.test_suite_recovery.Recovery.test_failed_before_mkdir` |
| `w8close_a23_signed` | W8 | i2/entry/readiness.py:425 | safety_stop | `i2.tests.entry.test_suite_recovery.Recovery.test_unsigned_intent_only` |
| `w8close_a23_try` | W8 | i2/entry/readiness.py:236 | safety_stop | `i2.tests.entry.test_suite_recovery.Recovery.test_two_results` |
| `w8close_b01_binding` | W8 | i2/entry/review.py:430 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_missing` |
| `w8close_b01_body_start` | W8 | i2/entry/witnesses.py:220 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_certification` | W8 | i2/entry/witnesses.py:148 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_read_after_release` |
| `w8close_b01_connection` | W8 | i2/entry/witnesses.py:209 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_declared_object` | W8 | i2/entry/witnesses.py:216 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_distinct` | W8 | i2/entry/review.py:428 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_unbound` |
| `w8close_b01_duplicate` | W8 | i2/entry/review.py:426 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_unbound` |
| `w8close_b01_exact` | W8 | i2/entry/witnesses.py:250 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_byte_disagreement` |
| `w8close_b01_first_payload` | W8 | i2/entry/witnesses.py:215 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_header` | W8 | i2/entry/witnesses.py:212 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_header_clock` | W8 | i2/entry/witnesses.py:246 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_header_seq` | W8 | i2/entry/witnesses.py:245 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_inode` | W8 | i2/entry/review.py:424 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_pinned` |
| `w8close_b01_launcher` | W8 | i2/entry/review.py:422 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_pinned` |
| `w8close_b01_offset` | W8 | i2/entry/witnesses.py:249 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_origin` | W8 | i2/entry/review.py:426 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_non_spawn` |
| `w8close_b01_owners` | W8 | i2/entry/review.py:428 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_unbound` |
| `w8close_b01_partial_ref` | W8 | i2/entry/witnesses.py:219 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_payload` | W8 | i2/entry/witnesses.py:214 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_payload_clock` | W8 | i2/entry/witnesses.py:246 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_payload_seq` | W8 | i2/entry/witnesses.py:245 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_pin` | W8 | i2/entry/review.py:405 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_pinned` |
| `w8close_b01_positive` | W8 | i2/entry/witnesses.py:250 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_header_only` |
| `w8close_b01_positive_inode` | W8 | i2/entry/review.py:427 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_unbound` |
| `w8close_b01_raw_action` | W8 | i2/entry/witnesses.py:222 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_raw_begin` | W8 | i2/entry/witnesses.py:222 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_raw_end` | W8 | i2/entry/witnesses.py:222 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_raw_seq` | W8 | i2/entry/witnesses.py:247 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_same_time_wrong_order` |
| `w8close_b01_read_clock` | W8 | i2/entry/witnesses.py:247 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_read_clock` |
| `w8close_b01_read_emission` | W8 | i2/entry/witnesses.py:247 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_read_return` | W8 | i2/entry/witnesses.py:247 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_reader` | W8 | i2/entry/witnesses.py:210 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_role_map` | W8 | i2/entry/review.py:429 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_substitution` |
| `w8close_b01_run` | W8 | i2/entry/review.py:429 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_pinned` |
| `w8close_b01_scope` | W8 | i2/entry/review.py:420 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_substitution` |
| `w8close_b01_shown_clock` | W8 | i2/entry/witnesses.py:246 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_shown_seq` | W8 | i2/entry/witnesses.py:245 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_size` | W8 | i2/entry/witnesses.py:217 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_writer_length` |
| `w8close_b01_slot` | W8 | i2/entry/review.py:429 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_pinned` |
| `w8close_b01_spawn` | W8 | i2/entry/review.py:426 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_non_spawn` |
| `w8close_b01_stream` | W8 | i2/entry/witnesses.py:207 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_strict` | W8 | i2/entry/witnesses.py:250 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_full` |
| `w8close_b01_version` | W8 | i2/entry/review.py:429 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Endpoints.test_pinned` |
| `w8close_b01_visible` | W8 | i2/entry/witnesses.py:213 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_visible_clock` | W8 | i2/entry/witnesses.py:246 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_visible_object` | W8 | i2/entry/witnesses.py:216 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_visible_ref` | W8 | i2/entry/witnesses.py:218 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_visible_seq` | W8 | i2/entry/witnesses.py:245 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_visual_zero` | W8 | i2/entry/witnesses.py:216 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8close_b01_writer` | W8 | i2/entry/witnesses.py:206 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_actual_read` |
| `w8ctrl_coverage` | W8 | i2/capture/safety.py:49 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_invalid` |
| `w8ctrl_cpu_us` | W8 | i2/entry/witnesses.py:323 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_export` |
| `w8ctrl_dispatch` | W8 | i2/entry/q11_operator.py:36 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_children` |
| `w8ctrl_empty` | W8 | i2/entry/supervisor.py:89 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_parent` |
| `w8ctrl_error` | W8 | i2/entry/supervisor.py:571 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_unreadable` |
| `w8ctrl_forward` | W8 | i2/entry/supervisor.py:863 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_real_grid` |
| `w8ctrl_gauge` | W8 | i2/entry/supervisor.py:663 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_real_grid` |
| `w8ctrl_generation` | W8 | i2/capture/safety.py:51 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_invalid` |
| `w8ctrl_host` | W8 | i2/entry/witnesses.py:321 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_export` |
| `w8ctrl_input` | W8 | i2/entry/supervisor.py:88 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_parent` |
| `w8ctrl_joins` | W8 | i2/entry/supervisor.py:805 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_joins` |
| `w8ctrl_label` | W8 | i2/entry/witnesses.py:323 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_export` |
| `w8ctrl_loss` | W8 | i2/entry/supervisor.py:570 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_unreadable` |
| `w8ctrl_omit` | W8 | i2/entry/supervisor.py:563 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_omission` |
| `w8ctrl_peak_B` | W8 | i2/entry/witnesses.py:323 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_export` |
| `w8ctrl_pin` | W8 | i2/capture/safety.py:51 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_invalid` |
| `w8ctrl_post` | W8 | i2/entry/supervisor.py:877 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_through_wait` |
| `w8ctrl_ppid` | W8 | i2/entry/supervisor.py:91 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_parent` |
| `w8ctrl_pre` | W8 | i2/entry/supervisor.py:855 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_parent` |
| `w8ctrl_read` | W8 | i2/entry/supervisor.py:568 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_boundary` |
| `w8ctrl_rehearse` | W8 | i2/entry/q11_operator.py:127 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_rehearse` |
| `w8ctrl_replay` | W8 | i2/entry/records.py:99 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_grid` |
| `w8ctrl_replay_present` | W8 | i2/entry/records.py:107 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_seal` |
| `w8ctrl_replay_tail` | W8 | i2/entry/records.py:108 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_seal` |
| `w8ctrl_roster` | W8 | i2/entry/supervisor.py:573 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_boundary` |
| `w8ctrl_row` | W8 | i2/entry/supervisor.py:566 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_boundary` |
| `w8ctrl_rss_B` | W8 | i2/entry/witnesses.py:323 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_export` |
| `w8ctrl_seal` | W8 | i2/entry/supervisor.py:771 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_real_grid` |
| `w8ctrl_seal_pin` | W8 | i2/entry/supervisor.py:772 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_real_grid` |
| `w8ctrl_sealed` | W8 | i2/entry/supervisor.py:879 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_seal` |
| `w8ctrl_self` | W8 | i2/entry/supervisor.py:83 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_children` |
| `w8ctrl_source` | W8 | i2/entry/witnesses.py:322 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_export` |
| `w8ctrl_start` | W8 | i2/entry/supervisor.py:92 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_parent` |
| `w8ctrl_tail` | W8 | i2/entry/supervisor.py:773 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_real_grid` |
| `w8ctrl_threads` | W8 | i2/entry/witnesses.py:323 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_export` |
| `w8ctrl_unit` | W8 | i2/entry/witnesses.py:324 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_export` |
| `w8ctrl_usage` | W8 | i2/entry/supervisor.py:574 | safety_stop | `i2.tests.entry.test_controller.Accounting.test_boundary` |
| `w8ctrl_wait` | W8 | i2/entry/supervisor.py:878 | safety_stop | `i2.tests.entry.test_controller.DispatchPin.test_through_wait` |
| `w8fix_native_loss_role` | W8 | i2/entry/setup.py:264 | safety_stop | `i2.tests.joined.test_joined.PythonDefects.test_A01_native_loss_attribution` |
| `w8fix_w1_bounded` | W8 | i2/entry/review.py:38 | treatment_validity | `i2.tests.joined.test_joined.PythonDefects.test_B04_review_reads_real_W1_ledger` |
| `w8lead_allowance` | W8 | i2/entry/live.py:33 | engineering_acceptance | `i2.tests.entry.test_action_vectors.SpendLead.test_inspection` |
| `w8lead_commit_equal` | W8 | i2/entry/series.py:189 | safety_stop | `i2.tests.entry.test_action_vectors.SpendLead.test_commit_at_floor` |
| `w8lead_commit_short` | W8 | i2/entry/series.py:189 | safety_stop | `i2.tests.entry.test_action_vectors.SpendLead.test_lost_lead` |
| `w8lead_inspect_equal` | W8 | i2/entry/deployment.py:101 | engineering_acceptance | `i2.tests.entry.test_action_vectors.SpendLead.test_inspection` |
| `w8lead_inspect_short` | W8 | i2/entry/deployment.py:101 | engineering_acceptance | `i2.tests.entry.test_action_vectors.SpendLead.test_inspection` |
| `w8live2_abort` | W8 | moq-transport/src/session/wiring/meter.rs:329 | engineering_acceptance | `session::wiring::meter::w4::abort_started_monitor` |
| `w8live2_anchor` | W8 | moq-transport/src/i1/dispatch/relay.rs:167 | engineering_acceptance | `delayed_consecutive_anchors` |
| `w8live2_defer` | W8 | moq-transport/src/session/wiring.rs:707 | engineering_acceptance | `session::wiring::settle_tests::late_quinn_proof` |
| `w8live2_isolate` | W8 | moq-transport/src/session/wiring/meter.rs:324 | engineering_acceptance | `session::wiring::meter::w4::blocked_executor_grid` |
| `w8live2_late_code` | W8 | moq-transport/src/session/wiring.rs:498 | engineering_acceptance | `session::wiring::settle_tests::conflicting_late_causes` |
| `w8live2_late_local` | W8 | moq-transport/src/session/wiring.rs:497 | engineering_acceptance | `session::wiring::settle_tests::conflicting_late_causes` |
| `w8live2_local_time` | W8 | moq-transport/src/session/wiring.rs:528 | engineering_acceptance | `session::wiring::settle_tests::intentional_local` |
| `w8live2_meter_completion` | W8 | moq-transport/src/session/wiring/meter.rs:314 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w8live2_meter_lock` | W8 | moq-transport/src/session/wiring/meter.rs:314 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w8live2_meter_wake` | W8 | moq-transport/src/session/wiring/meter.rs:314 | engineering_acceptance | `session::wiring::meter::w4::batches` |
| `w8live2_proxy_exit` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:347 | engineering_acceptance | `release::tests::failed_sender_stops_io` |
| `w8live2_proxy_seal` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:342 | engineering_acceptance | `release::tests::failed_sender_stops_io` |
| `w8live2_proxy_signal` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:70 | engineering_acceptance | `release::tests::failed_sender_stops_io` |
| `w8live2_proxy_trip` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:301 | engineering_acceptance | `release::tests::failed_sender_stops_io` |
| `w8live2_recheck` | W8 | moq-transport/src/session/wiring.rs:734 | engineering_acceptance | `session::wiring::settle_tests::late_quinn_proof` |
| `w8live2_rss_bound` | W8 | i2/entry/supervisor.py:831 | safety_stop | `i2.tests.entry.test_live2.Peaks.test_fields` |
| `w8live2_rss_cpu` | W8 | i2/entry/supervisor.py:836 | safety_stop | `i2.tests.entry.test_live2.Peaks.test_fields` |
| `w8live2_rss_exit` | W8 | i2/entry/supervisor.py:823 | safety_stop | `i2.tests.entry.test_live2.Peaks.test_generation` |
| `w8live2_rss_hwm` | W8 | i2/entry/supervisor.py:832 | safety_stop | `i2.tests.entry.test_live2.Peaks.test_fields` |
| `w8live2_rss_max` | W8 | i2/entry/supervisor.py:839 | safety_stop | `i2.tests.entry.test_live2.Peaks.test_peaks` |
| `w8live2_rss_sample` | W8 | i2/entry/supervisor.py:839 | safety_stop | `i2.tests.entry.test_live2.Peaks.test_peaks` |
| `w8live2_rss_start` | W8 | i2/entry/supervisor.py:827 | safety_stop | `i2.tests.entry.test_live2.Peaks.test_generation` |
| `w8live2_rss_wait` | W8 | i2/entry/supervisor.py:839 | safety_stop | `i2.tests.entry.test_live2.Peaks.test_peaks` |
| `w8live2_sender_quiet` | W8 | i2/entry/supervisor.py:265 | engineering_acceptance | `i2.tests.entry.test_live2.Shutdown.test_quiet_sender` |
| `w8live2_sender_signal` | W8 | i2/entry/supervisor.py:269 | engineering_acceptance | `i2.tests.entry.test_live2.Shutdown.test_failed_sender` |
| `w8live2_sender_status` | W8 | i2/entry/supervisor.py:270 | engineering_acceptance | `i2.tests.entry.test_live2.Shutdown.test_failed_sender` |
| `w8live2_settle` | W8 | moq-transport/src/i1/dispatch/relay.rs:68 | engineering_acceptance | `i1::dispatch::relay::stale_settlement_writes_nothing` |
| `w8live2_typed` | W8 | moq-transport/src/session/wiring.rs:710 | engineering_acceptance | `session::wiring::settle_tests::late_quinn_proof` |
| `w8live2_unproved` | W8 | moq-transport/src/session/wiring.rs:735 | engineering_acceptance | `session::wiring::settle_tests::typed_terminals` |
| `w8live3_capsule` | W8 | moq-transport/src/session/wiring.rs:529 | engineering_acceptance | `session::wiring::settle_tests::live3::end_transaction` |
| `w8live3_capture` | W8 | moq-transport/src/session/wiring.rs:703 | engineering_acceptance | `session::wiring::settle_tests::live3::first_cause_survives` |
| `w8live3_conflict` | W8 | moq-transport/src/session/wiring/close.rs:16 | engineering_acceptance | `session::wiring::settle_tests::live3::first_cause_survives` |
| `w8live3_drain` | W8 | moq-transport/src/session/wiring/close.rs:80 | engineering_acceptance | `session::wiring::settle_tests::live3::end_transaction` |
| `w8live3_first` | W8 | moq-transport/src/session/wiring/close.rs:39 | engineering_acceptance | `session::wiring::settle_tests::live3::first_cause_survives` |
| `w8live3_http3` | W8 | moq-transport/src/session/wiring/close.rs:56 | engineering_acceptance | `session::wiring::settle_tests::live3::first_cause_survives` |
| `w8live3_initiator` | W8 | moq-transport/src/session/wiring.rs:527 | engineering_acceptance | `session::wiring::settle_tests::live3::end_transaction` |
| `w8live3_media_default` | W8 | i2/capture/storage.py:33 | safety_stop | `i2.tests.entry.test_live3.Media.test_default` |
| `w8live3_media_limit` | W8 | i2/capture/storage.py:26 | safety_stop | `i2.tests.entry.test_live3.Media.test_upper` |
| `w8live3_raw` | W8 | moq-transport/src/session/wiring/close.rs:115 | engineering_acceptance | `session::wiring::settle_tests::live3::end_transaction` |
| `w8live3_reason` | W8 | moq-transport/src/session/wiring.rs:529 | engineering_acceptance | `session::wiring::settle_tests::live3::end_transaction` |
| `w8live3_reply` | W8 | moq-transport/src/session/wiring/close.rs:57 | engineering_acceptance | `session::wiring::settle_tests::live3::first_cause_survives` |
| `w8live3_role` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:532 | engineering_acceptance | `integrated::tests::missing_native_close_fails` |
| `w8live3_saved` | W8 | moq-transport/src/session/wiring/close.rs:114 | engineering_acceptance | `session::wiring::settle_tests::live3::end_transaction` |
| `w8live3_session` | W8 | moq-transport/src/session/wiring/close.rs:114 | engineering_acceptance | `session::wiring::settle_tests::live3::end_transaction` |
| `w8live3_typed` | W8 | moq-transport/src/session/wiring/close.rs:47 | engineering_acceptance | `session::wiring::settle_tests::live3::first_cause_survives` |
| `w8live3_verdict` | W8 | moq-transport/src/session/wiring/close.rs:115 | engineering_acceptance | `session::wiring::settle_tests::live3::end_transaction` |
| `w8live4_quinn_capability` | W8 | i2/capture/quinn.py:33 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w8live4_quinn_encoded` | W8 | i2/capture/quinn.py:151 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w8live4_quinn_handoff` | W8 | i2/capture/quinn.py:135 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w8live4_quinn_padding` | W8 | i2/capture/quinn.py:143 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w8live4_quinn_repeat` | W8 | i2/capture/quinn.py:144 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w8live4_quinn_state` | W8 | i2/capture/quinn.py:145 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w8live4_quinn_terminal` | W8 | i2/capture/quinn.py:147 | engineering_acceptance | `i2/tests/capture/probe.rs` |
| `w8live4_relay_budget` | W8 | moq-transport/src/session/wiring/close.rs:103 | engineering_acceptance | `session::wiring::settle_tests::live4::never_writable` |
| `w8live4_relay_counter` | W8 | moq-transport/src/session/wiring/close.rs:105 | engineering_acceptance | `session::wiring::settle_tests::live4::never_writable` |
| `w8live4_relay_handoff` | W8 | moq-transport/src/session/wiring/close.rs:108 | engineering_acceptance | `session::wiring::settle_tests::live4::teardown_fence` |
| `w8live4_relay_wait` | W8 | moq-transport/src/session/wiring/close.rs:100 | engineering_acceptance | `session::wiring::settle_tests::live4::teardown_fence` |
| `w8live_admission` | W8 | i2/replay/work.py:341 | engineering_acceptance | `i2.tests.integration.test_live_admission.Admission.test_locked_admission` |
| `w8live_closed_admission` | W8 | i2/entry/witnesses.py:178 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_gate_fence` |
| `w8live_closed_gate` | W8 | i2/entry/witnesses.py:176 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_gate_fence` |
| `w8live_complete` | W8 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:35 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w8live_connect` | W8 | moq-transport/src/session/error.rs:170 | engineering_acceptance | `session::wiring::settle_tests::connect_eof_needs_proof` |
| `w8live_crossing` | W8 | i2/entry/witnesses.py:227 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_first_crossing` |
| `w8live_diag_binary` | W8 | i2/entry/diagnostics.py:21 | safety_stop | `i2.tests.entry.test_diagnostics.Diagnostics.test_scrub` |
| `w8live_diag_block` | W8 | i2/entry/diagnostics.py:21 | safety_stop | `i2.tests.entry.test_diagnostics.Diagnostics.test_scrub` |
| `w8live_diag_bound` | W8 | i2/entry/diagnostics.py:6 | safety_stop | `i2.tests.entry.test_diagnostics.Diagnostics.test_bound` |
| `w8live_diag_first` | W8 | i2/entry/diagnostics.py:27 | safety_stop | `i2.tests.entry.test_diagnostics.Diagnostics.test_bound` |
| `w8live_diag_pipes` | W8 | i2/entry/supervisor.py:153 | safety_stop | `i2.tests.entry.test_diagnostics.Diagnostics.test_first_error` |
| `w8live_diag_private` | W8 | i2/entry/diagnostics.py:52 | safety_stop | `i2.tests.entry.test_diagnostics.Diagnostics.test_first_error` |
| `w8live_diag_reap` | W8 | i2/entry/supervisor.py:184 | safety_stop | `i2.tests.entry.test_diagnostics.Diagnostics.test_first_error` |
| `w8live_diag_scrub` | W8 | i2/entry/diagnostics.py:54 | safety_stop | `i2.tests.entry.test_diagnostics.Diagnostics.test_scrub` |
| `w8live_diag_truncate` | W8 | i2/entry/diagnostics.py:27 | safety_stop | `i2.tests.entry.test_diagnostics.Diagnostics.test_bound` |
| `w8live_dispatch` | W8 | i2/capture/integrate.py:954 | engineering_acceptance | `i2.tests.integration.test_live_admission.Admission.test_dispatch_domain` |
| `w8live_fence_key` | W8 | i2/capture/integrate.py:18 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_scope` |
| `w8live_fence_prefix` | W8 | i2/capture/integrate.py:39 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_scope` |
| `w8live_fence_slot` | W8 | i2/capture/integrate.py:18 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_scope` |
| `w8live_fragment_clock` | W8 | i2/entry/witnesses.py:233 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_split_provenance` |
| `w8live_fragment_contiguous` | W8 | i2/entry/witnesses.py:242 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_split_provenance` |
| `w8live_fragment_count` | W8 | i2/entry/witnesses.py:234 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_split_provenance` |
| `w8live_fragment_object` | W8 | i2/entry/witnesses.py:244 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_split_provenance` |
| `w8live_idle` | W8 | moq-transport/src/session/wiring.rs:534 | engineering_acceptance | `session::wiring::settle_tests::pending_controls` |
| `w8live_join_cancel` | W8 | i2/entry/witnesses.py:173 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_certified` |
| `w8live_join_order` | W8 | i2/entry/witnesses.py:172 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_scope` |
| `w8live_local` | W8 | moq-transport/src/session/error.rs:171 | engineering_acceptance | `session::wiring::settle_tests::connect_eof_needs_proof` |
| `w8live_normalize` | W8 | moq-transport/src/session/wiring.rs:717 | engineering_acceptance | `session::wiring::settle_tests::typed_terminals` |
| `w8live_owners` | W8 | moq-transport/src/session/wiring.rs:845 | engineering_acceptance | `session::wiring::settle_tests::owner_timeout` |
| `w8live_partial` | W8 | moq-transport/src/session/wiring/sub/barrier.rs:32 | engineering_acceptance | `session::wiring::sub::tests::lifecycle_barriers` |
| `w8live_payload` | W8 | skew-moq-spike/src/bin/i1_role/controller/barrier.rs:33 | engineering_acceptance | `tests::w2_source_split_and_independent_ticks` |
| `w8live_peer` | W8 | moq-transport/src/session/error.rs:165 | engineering_acceptance | `session::wiring::settle_tests::connect_eof_needs_proof` |
| `w8live_phase` | W8 | moq-transport/src/session/wiring.rs:535 | engineering_acceptance | `session::wiring::settle_tests::intentional_local` |
| `w8live_prior` | W8 | moq-transport/src/session/wiring.rs:814 | engineering_acceptance | `session::wiring::settle_tests::typed_terminals` |
| `w8live_receive` | W8 | moq-transport/src/session/wiring.rs:534 | engineering_acceptance | `session::wiring::settle_tests::typed_terminals` |
| `w8live_reset_code` | W8 | moq-transport/src/session/wiring/sub/mod.rs:290 | engineering_acceptance | `session::wiring::sub::tests::preprefix_candidate` |
| `w8live_reset_cursor` | W8 | moq-transport/src/session/wiring/sub/mod.rs:293 | engineering_acceptance | `session::wiring::sub::tests::preprefix_candidate` |
| `w8live_reset_scope` | W8 | moq-transport/src/session/wiring/sub/mod.rs:291 | engineering_acceptance | `session::wiring::sub::tests::preprefix_candidate` |
| `w8live_reset_v1` | W8 | moq-transport/src/session/wiring/sub/mod.rs:292 | engineering_acceptance | `session::wiring::sub::tests::preprefix_candidate` |
| `w8live_signal_order` | W8 | i2/entry/witnesses.py:230 | engineering_acceptance | `i2.tests.entry.test_barrier_evidence.Partial.test_first_crossing` |
| `w8live_strict_d` | W8 | moq-transport/src/session/wiring.rs:535 | engineering_acceptance | `session::wiring::settle_tests::typed_terminals` |
| `w8live_terminal` | W8 | moq-transport/src/session/wiring.rs:715 | engineering_acceptance | `session::wiring::settle_tests::close_orders` |
| `w8live_tick_finish` | W8 | moq-transport/src/i1/fanout.rs:86 | engineering_acceptance | `integrated::tests::all_arms` |
| `w8live_tick_forward` | W8 | skew-moq-spike/src/bin/i1_role/integrated/data.rs:92 | engineering_acceptance | `integrated::tests::all_arms` |
| `w8live_tick_proof` | W8 | moq-transport/src/session/subscriber.rs:1531 | engineering_acceptance | `integrated::tests::all_arms` |
| `w8live_transport` | W8 | moq-transport/src/session/error.rs:165 | engineering_acceptance | `session::wiring::settle_tests::connect_eof_needs_proof` |
| `w8live_unopened` | W8 | i2/entry/witnesses.py:194 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_certified` |
| `w8live_unopened_order` | W8 | i2/entry/witnesses.py:192 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_scope` |
| `w8live_unopened_work` | W8 | i2/entry/witnesses.py:187 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_scope` |
| `w8live_v1_binding` | W8 | i2/capture/integrate.py:57 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_reset_join` |
| `w8live_v1_code` | W8 | i2/capture/integrate.py:65 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_reset_join` |
| `w8live_v1_fixture` | W8 | i2/capture/receiver.py:182 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_provisional_receiver` |
| `w8live_v1_late` | W8 | i2/replay/work.py:194 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_after_cancel` |
| `w8live_v1_object` | W8 | i2/capture/integrate.py:64 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_reset_join` |
| `w8live_v1_order` | W8 | i2/entry/witnesses.py:174 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_gate_fence` |
| `w8live_v1_proof` | W8 | i2/capture/receiver.py:184 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_provisional_receiver` |
| `w8live_v1_read` | W8 | i2/capture/integrate.py:69 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_reset_join` |
| `w8live_v1_ready` | W8 | i2/replay/work.py:176 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_after_cancel` |
| `w8live_v1_route` | W8 | i2/capture/integrate.py:1065 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_receiver_routing` |
| `w8live_v1_siblings` | W8 | i2/replay/work.py:162 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_after_cancel` |
| `w8live_v1_slot` | W8 | i2/replay/work.py:162 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_after_cancel` |
| `w8live_v1_time` | W8 | i2/capture/integrate.py:67 | engineering_acceptance | `i2.tests.entry.test_live_cancel.Cancellation.test_reset_join` |
| `w8live_write` | W8 | moq-transport/src/session/wiring.rs:855 | engineering_acceptance | `session::wiring::settle_tests::pending_controls` |
| `w8m_rs_ack_digest` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:417 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_ack_ledger` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:415 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_ack_path` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:416 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_ack_published` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:414 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_ack_request_digest` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:417 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_ack_return_stamp` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:415 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_ack_role` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:415 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_ack_run` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:415 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_ack_same_request` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:414 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_ack_staged` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:413 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_ack_withheld` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:413 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_actual_arm` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:265 | safety_stop | `integrated::tests::all_arms` |
| `w8m_rs_anchor_abort` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:49 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_actual` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:55 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_arm` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:30 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_bind` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:32 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_broken` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:72 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_duplicate` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:57 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_duplicate_arm` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:31 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_early` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:56 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_edge` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:56 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_equal` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:24 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_established` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:40 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_exact_arm` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:31 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_filter` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:190 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_anchor_forward` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:74 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_fresh` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:190 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_anchor_in_bin` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:58 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_inactive` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:44 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_inventory` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:53 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_job` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:23 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_last` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:56 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_latch` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:72 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_late` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:56 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_late_arm` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:31 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_loss` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:58 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_missing` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:57 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_monitor_exact` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:39 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_monitor_late` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:39 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_next` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:59 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_observe` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:72 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_other_session` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:35 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_phase` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:41 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_picture` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:21 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_policy` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:190 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_anchor_raw` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:50 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_raw_tie` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:48 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_raw_time` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:48 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_reader` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:22 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_reader_exact` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:44 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_reader_late` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:44 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_reading` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:45 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_receipt` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:57 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_receipt_tie` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:57 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_relay` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:190 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_anchor_restarted` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:39 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_retained` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:199 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_anchor_reversed` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:24 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_route` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:191 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_anchor_scheduled` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:54 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_scheduled_next` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:56 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_sequence` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:48 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_session` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:22 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_stop_i2_accept_stop` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:62 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_stop_i2_monitor_end` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:62 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_stop_revoke` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:62 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_stop_skipped_samples` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:62 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_through` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:60 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_through_early` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:60 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_through_reader` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:60 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_through_tie` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:60 | treatment_validity | `integrated::coverage::checks::anchor_grid_edges` |
| `w8m_rs_anchor_ticks` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:25 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_two_readers` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:44 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_unrelated` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:69 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_upstream` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:28 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_valid` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:23 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_validation_route` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:19 | treatment_validity | `integrated::coverage::checks::anchor_sequence_and_session` |
| `w8m_rs_anchor_wrap_anchorreader` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:70 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_wrap_i2_accept_stop` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:70 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_wrap_i2_arm` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:69 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_wrap_i2_monitor_end` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:70 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_wrap_i2_monitor_start` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:69 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_wrap_i2_raw` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:70 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_wrap_i2_stats` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:70 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_wrap_revoke` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:70 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_wrap_skipped_samples` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:70 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_anchor_wrap_validation` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:69 | treatment_validity | `integrated::coverage::checks::anchor_loss_then_recovery` |
| `w8m_rs_application_published` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:408 | engineering_acceptance | `release::tests::extension_before_application` |
| `w8m_rs_application_staged` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:408 | engineering_acceptance | `release::tests::extension_before_application` |
| `w8m_rs_application_withheld` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:407 | engineering_acceptance | `release::tests::extension_before_application` |
| `w8m_rs_apply_after_upper` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:406 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_apply_at_lower` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:406 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_apply_at_upper` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:406 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_apply_before_lower` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:406 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_apply_clock` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:405 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_apply_equal` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:412 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_apply_error` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:410 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_apply_health` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:409 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_apply_regress` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:412 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_apply_request` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:407 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_apply_return` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:411 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_apply_window` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:412 | engineering_acceptance | `release::tests::extension_superseded_during_apply` |
| `w8m_rs_arm_after` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:335 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_arm_at` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:335 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_arm_binding` | W8 | moq-transport/src/session/wiring/interlock.rs:22 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_cleanup` | W8 | moq-transport/src/session/wiring/interlock.rs:29 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_document` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:259 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_arm_drops` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:256 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_arm_emit` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:258 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_arm_exclusive` | W8 | moq-transport/src/session/wiring/interlock.rs:24 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_file_sync` | W8 | moq-transport/src/session/wiring/interlock.rs:27 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_generation` | W8 | moq-transport/src/session/wiring/interlock.rs:22 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_high` | W8 | moq-transport/src/session/wiring/interlock.rs:12 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_inode` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:256 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_arm_install` | W8 | moq-transport/src/session/wiring/interlock.rs:33 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_installed_generation` | W8 | moq-transport/src/session/wiring/interlock.rs:33 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_json` | W8 | moq-transport/src/session/wiring/interlock.rs:25 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_lf` | W8 | moq-transport/src/session/wiring/interlock.rs:26 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_live` | W8 | moq-transport/src/session/wiring/interlock.rs:12 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_lock_path` | W8 | moq-transport/src/session/wiring/interlock.rs:17 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_max` | W8 | moq-transport/src/session/wiring/interlock.rs:12 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_min` | W8 | moq-transport/src/session/wiring/interlock.rs:12 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_mode` | W8 | moq-transport/src/session/wiring/interlock.rs:24 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_no_replace` | W8 | moq-transport/src/session/wiring/interlock.rs:28 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_overflow` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:256 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_arm_parent_sync` | W8 | moq-transport/src/session/wiring/interlock.rs:30 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_port` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:256 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_arm_process` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:259 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_arm_readback` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:257 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_arm_record_error` | W8 | moq-transport/src/session/wiring/interlock.rs:32 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_relay` | W8 | moq-transport/src/session/wiring/interlock.rs:13 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_request` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:257 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_arm_role` | W8 | moq-transport/src/session/wiring/interlock.rs:22 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_run` | W8 | moq-transport/src/session/wiring/interlock.rs:21 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_serial` | W8 | moq-transport/src/session/wiring/interlock.rs:18 | safety_stop | `integrated::tests::arm_serializes_with_release` |
| `w8m_rs_arm_source` | W8 | moq-transport/src/session/wiring/interlock.rs:13 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_target` | W8 | moq-transport/src/session/wiring/interlock.rs:19 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_temporary` | W8 | moq-transport/src/session/wiring/interlock.rs:20 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_time` | W8 | moq-transport/src/session/wiring/interlock.rs:22 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_upload_key` | W8 | moq-transport/src/session/wiring/interlock.rs:15 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_upload_leg` | W8 | moq-transport/src/session/wiring/interlock.rs:14 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_version` | W8 | moq-transport/src/session/wiring/interlock.rs:21 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_viewer` | W8 | moq-transport/src/session/wiring/interlock.rs:13 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_viewer_key` | W8 | moq-transport/src/session/wiring/interlock.rs:15 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_viewer_leg` | W8 | moq-transport/src/session/wiring/interlock.rs:14 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_arm_zero` | W8 | moq-transport/src/session/wiring/interlock.rs:12 | safety_stop | `integrated::tests::arm_sync_collision` |
| `w8m_rs_barrier_address` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:73 | engineering_acceptance | `release::tests::w8_b01_descriptor_scope` |
| `w8m_rs_barrier_clone` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:519 | safety_stop | `i2_glue::tests::w8_b01_real_owners` |
| `w8m_rs_barrier_count` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:40 | engineering_acceptance | `release::tests::w8_b01_descriptor_scope` |
| `w8m_rs_barrier_dgram` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:72 | engineering_acceptance | `release::tests::w8_b01_descriptor_scope` |
| `w8m_rs_barrier_fixture` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:60 | engineering_acceptance | `release::tests::w8_b01_descriptor_scope` |
| `w8m_rs_barrier_owner` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:524 | safety_stop | `i2_glue::tests::w8_b01_real_owners` |
| `w8m_rs_barrier_peer` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:72 | engineering_acceptance | `release::tests::w8_b01_descriptor_scope` |
| `w8m_rs_barrier_relay` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:60 | engineering_acceptance | `release::tests::w8_b01_descriptor_scope` |
| `w8m_rs_barrier_required` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:61 | engineering_acceptance | `release::tests::w8_b01_descriptor_scope` |
| `w8m_rs_barrier_reserved` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:63 | engineering_acceptance | `release::tests::w8_b01_descriptor_scope` |
| `w8m_rs_barrier_role` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:60 | engineering_acceptance | `release::tests::w8_b01_descriptor_scope` |
| `w8m_rs_barrier_shared` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:60 | engineering_acceptance | `release::tests::w8_b01_descriptor_scope` |
| `w8m_rs_barrier_transfer` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:503 | safety_stop | `i2_glue::tests::w8_b01_real_owners` |
| `w8m_rs_barrier_type` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:71 | engineering_acceptance | `release::tests::w8_b01_descriptor_scope` |
| `w8m_rs_before_ready` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:435 | engineering_acceptance | `release::tests::setup_stop_identity` |
| `w8m_rs_bind_decision` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:310 | engineering_acceptance | `release::tests::bind_decision_before_use` |
| `w8m_rs_bound_journal` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:521 | safety_stop | `i2_glue::tests::late_prepare_seals_and_joins` |
| `w8m_rs_bytes_input` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:289 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_cancel_cancel` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:460 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_cancel_cut` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:553 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_cancel_disposal_count` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:551 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_cancel_disposals` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:551 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_cancel_drops` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:556 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_cancel_errors` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:555 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_cancel_io_abort` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:450 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_cancel_io_join` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:459 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_cancel_lease_id` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:456 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_cancel_lease_kind` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:456 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_cancel_leases` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:455 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_cancel_links` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:442 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_cancel_monitor_abort` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:451 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_cancel_monitor_join` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:459 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_cancel_overflow` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:555 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_cancel_panic` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:460 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_cancel_record` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:554 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_cancel_reference` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:552 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_cancel_remove` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:456 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_cancel_result` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:464 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_cancel_retain` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:460 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_cancel_setup` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:651 | safety_stop | `i2_glue::tests::w8_b01_real_owners` |
| `w8m_rs_cancel_short` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:555 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_cancel_stopped` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:555 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_check_busy` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:81 | treatment_validity | `release::tests::post_grant_inhibit` |
| `w8m_rs_check_health` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:76 | treatment_validity | `release::tests::post_grant_inhibit` |
| `w8m_rs_check_lock` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:80 | treatment_validity | `release::tests::post_grant_inhibit` |
| `w8m_rs_check_malformed` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:103 | treatment_validity | `release::tests::post_grant_inhibit` |
| `w8m_rs_check_marker` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:84 | treatment_validity | `release::tests::post_grant_inhibit` |
| `w8m_rs_check_records` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:94 | treatment_validity | `release::tests::post_grant_inhibit` |
| `w8m_rs_check_revocation` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:92 | treatment_validity | `release::tests::post_grant_inhibit` |
| `w8m_rs_check_wait` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:87 | treatment_validity | `release::tests::post_grant_inhibit` |
| `w8m_rs_close_after_end` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:580 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_close_and` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:108 | treatment_validity | `release::tests::fence_after_both_senders` |
| `w8m_rs_close_error` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:109 | treatment_validity | `release::tests::fence_after_both_senders` |
| `w8m_rs_close_initial` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:105 | treatment_validity | `release::tests::fence_after_both_senders` |
| `w8m_rs_close_latch` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:112 | treatment_validity | `release::tests::fence_after_both_senders` |
| `w8m_rs_close_observed` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:579 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_close_path` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:581 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_close_published` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:580 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_close_reason` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:577 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_close_relay` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:106 | treatment_validity | `release::tests::relay_last_sender` |
| `w8m_rs_closed_state` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:306 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_completion_digest` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:592 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_completion_encoded` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:592 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_completion_error` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:593 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_completion_path` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:590 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_completion_reserved` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:592 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_completion_role` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:591 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_completion_run` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:591 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_completion_time` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:591 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_completion_version` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:591 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_control_active` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:115 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_beat` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:65 | safety_stop | `release::tests::progress::signal_sampling_and_exit` |
| `w8m_rs_control_beat_probe` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:165 | safety_stop | `release::tests::progress::signal_sampling_and_exit` |
| `w8m_rs_control_before_drain` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:128 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_busy` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:130 | safety_stop | `release::tests::progress::revocation_disappears` |
| `w8m_rs_control_cached` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:47 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_cadence` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:119 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_cadence_exact` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:119 | safety_stop | `release::tests::progress::revocation_disappears` |
| `w8m_rs_control_candidate` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:112 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_candidate_bound` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:118 | safety_stop | `release::tests::progress::overdue_candidate` |
| `w8m_rs_control_candidate_cadence` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:119 | safety_stop | `release::tests::progress::overdue_candidate` |
| `w8m_rs_control_deadline` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:73 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_delay` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:48 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_digest` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:362 | engineering_acceptance | `release::tests::publication_bytes_and_order` |
| `w8m_rs_control_drain` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:128 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_drain_bit` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:51 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_early_stop` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:132 | safety_stop | `release::tests::progress::revocation_disappears` |
| `w8m_rs_control_exact` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:184 | safety_stop | `release::tests::progress::signal_sampling_and_exit` |
| `w8m_rs_control_existing` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:138 | safety_stop | `release::tests::progress::revocation_disappears` |
| `w8m_rs_control_fault` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:103 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_fault_status` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:174 | safety_stop | `release::tests::progress::pending_shutdown_and_withhold` |
| `w8m_rs_control_finished` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:160 | safety_stop | `release::tests::progress::signal_sampling_and_exit` |
| `w8m_rs_control_grant` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:128 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_grant_bit` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:50 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_halt` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:40 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_halted` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:46 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_join` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:198 | safety_stop | `release::tests::progress::signal_sampling_and_exit` |
| `w8m_rs_control_live` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:184 | safety_stop | `release::tests::progress::signal_sampling_and_exit` |
| `w8m_rs_control_manual_candidate` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:57 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_manual_closed` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:65 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_manual_drain` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:190 | safety_stop | `release::tests::progress::manual_stop_causes` |
| `w8m_rs_control_manual_finish` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:201 | safety_stop | `release::tests::progress::manual_stop_causes` |
| `w8m_rs_control_manual_grant` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:49 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_manual_health` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:63 | safety_stop | `release::tests::progress::manual_stop_causes` |
| `w8m_rs_control_manual_pending` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:190 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_manual_permission` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:190 | safety_stop | `release::tests::progress::manual_stop_causes` |
| `w8m_rs_control_manual_poll_error` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:58 | safety_stop | `release::tests::progress::manual_stop_causes` |
| `w8m_rs_control_manual_records` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:64 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_manual_withhold` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:56 | safety_stop | `release::tests::progress::manual_stop_causes` |
| `w8m_rs_control_mismatch` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:102 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_monitor_beat` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:91 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_monitor_cancel` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:98 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_monitor_deadline` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:89 | safety_stop | `release::tests::progress::pending_before_deadline` |
| `w8m_rs_control_monitor_error` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:96 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_monitor_health` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:90 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_monitor_late` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:89 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_monitor_live` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:87 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_monitor_owner` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:171 | safety_stop | `release::tests::progress::pending_before_deadline` |
| `w8m_rs_control_monitor_quit` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:87 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_monitor_return` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:101 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_monitor_stop` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:97 | safety_stop | `release::tests::progress::stop_before_join` |
| `w8m_rs_control_next` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:120 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_observer_deadline` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:78 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_observer_delivery` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:104 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_observer_error` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:102 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_observer_owner` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:76 | safety_stop | `release::tests::progress::pending_before_deadline` |
| `w8m_rs_control_observer_panic` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:102 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_observer_quit` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:77 | safety_stop | `release::tests::progress::pending_shutdown_and_withhold` |
| `w8m_rs_control_pending_drain` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:53 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_pending_exit` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:84 | safety_stop | `release::tests::progress::pending_shutdown_and_withhold` |
| `w8m_rs_control_pending_fault` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:55 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_pending_health` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:52 | safety_stop | `release::tests::progress::manual_stop_causes` |
| `w8m_rs_control_pending_inclusive` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:51 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_pending_late` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:51 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_pending_retry` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:80 | safety_stop | `release::tests::progress::pending_before_deadline` |
| `w8m_rs_control_pending_stop` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:110 | safety_stop | `release::tests::progress::pending_shutdown_and_withhold` |
| `w8m_rs_control_post_grant_deadline` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:118 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_post_progress` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:145 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_probe_dir` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:360 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_probe_file` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:354 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_probe_order` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:360 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_probe_path` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:1626 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_probe_phase` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:1627 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_probe_stage` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:354 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_probe_status` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:360 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_probe_sync` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:1627 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_promote` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:124 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_promote_clock` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:125 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_promote_inclusive` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:118 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_proof` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:139 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_propagate` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:141 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_quit` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:197 | safety_stop | `release::tests::progress::signal_sampling_and_exit` |
| `w8m_rs_control_quit_revoking` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:115 | safety_stop | `release::tests::progress::revoke_before_quit` |
| `w8m_rs_control_rate` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:47 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_released` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:36 | safety_stop | `release::tests::progress::manual_stop_causes` |
| `w8m_rs_control_retain` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:126 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_return_deadline` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:103 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_revocation_check` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:121 | safety_stop | `release::tests::progress::revocation_disappears` |
| `w8m_rs_control_revoked` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:101 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_revoking` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:133 | safety_stop | `release::tests::progress::revocation_disappears` |
| `w8m_rs_control_sample` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:186 | safety_stop | `release::tests::progress::signal_sampling_and_exit` |
| `w8m_rs_control_specific` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:174 | safety_stop | `release::tests::progress::pending_shutdown_and_withhold` |
| `w8m_rs_control_stale` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:184 | safety_stop | `release::tests::progress::signal_sampling_and_exit` |
| `w8m_rs_control_stamp` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:184 | safety_stop | `release::tests::progress::signal_sampling_and_exit` |
| `w8m_rs_control_start` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:170 | safety_stop | `release::tests::progress::pending_before_deadline` |
| `w8m_rs_control_state` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:183 | safety_stop | `release::tests::progress::signal_sampling_and_exit` |
| `w8m_rs_control_stop` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:184 | safety_stop | `release::tests::progress::signal_sampling_and_exit` |
| `w8m_rs_control_stop_bit` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:52 | safety_stop | `release::tests::progress::pending_shutdown_and_withhold` |
| `w8m_rs_control_stopped` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:160 | safety_stop | `release::tests::progress::signal_sampling_and_exit` |
| `w8m_rs_control_terminal_poll` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:81 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_vanished` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:123 | safety_stop | `release::tests::progress::revocation_disappears` |
| `w8m_rs_control_verified` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:138 | safety_stop | `release::tests::progress::control_sync_outcomes` |
| `w8m_rs_control_watchdog` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:45 | safety_stop | `release::tests::progress::manual_release_bounds` |
| `w8m_rs_control_watchdog_equal` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:117 | safety_stop | `release::tests::progress::revocation_disappears` |
| `w8m_rs_control_withheld` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:111 | safety_stop | `release::tests::progress::pending_shutdown_and_withhold` |
| `w8m_rs_control_worker` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:172 | safety_stop | `release::tests::progress::promotion_and_drain` |
| `w8m_rs_control_worker_stop` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:173 | safety_stop | `release::tests::progress::pending_shutdown_and_withhold` |
| `w8m_rs_count_input` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:289 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_cut_order` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:333 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_cut_recheck` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:337 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_debit_count` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:291 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_debit_size` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:291 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_decision_append` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:83 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_backwards` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:57 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_clock_type` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:48 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_delimiter` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:46 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_early` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:73 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_early_timeout` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:37 | safety_stop | `release::decision::contract::decision_timeout_and_inode` |
| `w8m_rs_decision_empty_publication` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:73 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_equal` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:57 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_equal_first` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:73 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_equal_last` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:73 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_extent` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:42 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_follow_link` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:32 | safety_stop | `release::decision::contract::decision_timeout_and_inode` |
| `w8m_rs_decision_future` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:73 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_hardlinks` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:42 | safety_stop | `release::decision::contract::decision_timeout_and_inode` |
| `w8m_rs_decision_history_error` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:58 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_ignore_contents` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:44 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_ignore_error` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:38 | safety_stop | `release::decision::contract::decision_timeout_and_inode` |
| `w8m_rs_decision_inhibit_error` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:88 | safety_stop | `release::decision::contract::decision_sync_error` |
| `w8m_rs_decision_inhibited` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:69 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_inode` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:42 | safety_stop | `release::decision::contract::decision_timeout_and_inode` |
| `w8m_rs_decision_join_failure` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:128 | safety_stop | `release::decision::contract::decision_sync_error` |
| `w8m_rs_decision_join_panic` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:128 | safety_stop | `release::decision::contract::decision_sync_error` |
| `w8m_rs_decision_latch` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:57 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_late` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:73 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_lock_bypass` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:35 | safety_stop | `release::decision::contract::decision_timeout_and_inode` |
| `w8m_rs_decision_mode` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:42 | safety_stop | `release::decision::contract::decision_timeout_and_inode` |
| `w8m_rs_decision_noncanonical` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:47 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_phase` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:69 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_poison` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:93 | safety_stop | `release::decision::contract::decision_sync_error` |
| `w8m_rs_decision_poison_other_inode` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:92 | safety_stop | `release::decision::contract::decision_timeout_and_inode` |
| `w8m_rs_decision_publisher` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:55 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_regular` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:42 | safety_stop | `release::decision::contract::regular_decision_file` |
| `w8m_rs_decision_remember` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:55 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_repeated_inhibit` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:51 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_republish` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:55 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_run` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:52 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_running_inhibited` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:65 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_sequence` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:52 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_short_write` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:83 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_source` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:56 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_spawn_failure` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:121 | safety_stop | `release::decision::contract::decision_sync_error` |
| `w8m_rs_decision_sticky` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:80 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_trip_gate` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:113 | safety_stop | `release::decision::contract::decision_sync_error` |
| `w8m_rs_decision_trip_lost` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:114 | safety_stop | `release::decision::contract::decision_sync_error` |
| `w8m_rs_decision_trip_once` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:112 | safety_stop | `release::decision::contract::decision_sync_error` |
| `w8m_rs_decision_trip_sync` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:117 | safety_stop | `release::decision::contract::decision_sync_error` |
| `w8m_rs_decision_unlock` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:85 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_version` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:52 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_width` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:51 | safety_stop | `release::decision::contract::malformed_decision_history` |
| `w8m_rs_decision_write_order` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:82 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_write_run` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:81 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_write_source` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:82 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_write_state` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:82 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_decision_write_time` | W8 | skew-moq-spike/src/bin/i1_role/decision.rs:82 | safety_stop | `release::decision::contract::decision_stamp_boundaries` |
| `w8m_rs_descriptor_decimal` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:52 | engineering_acceptance | `release::tests::descriptor_identity_and_collisions` |
| `w8m_rs_descriptor_discard` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:43 | engineering_acceptance | `release::tests::descriptor_identity_and_collisions` |
| `w8m_rs_descriptor_extra` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:40 | engineering_acceptance | `release::tests::descriptor_identity_and_collisions` |
| `w8m_rs_descriptor_projection` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:63 | engineering_acceptance | `release::tests::descriptor_identity_and_collisions` |
| `w8m_rs_descriptor_tls` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:63 | engineering_acceptance | `release::tests::descriptor_identity_and_collisions` |
| `w8m_rs_directory_sync` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:361 | engineering_acceptance | `release::tests::publication_bytes_and_order` |
| `w8m_rs_discard_allow_revoked` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:301 | safety_stop | `release::tests::retained_revoked_discard` |
| `w8m_rs_discard_balanced` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:298 | safety_stop | `release::tests::failed_proxy_terminal` |
| `w8m_rs_discard_bound` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:314 | safety_stop | `release::tests::discard_until_empty` |
| `w8m_rs_discard_bytes` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:238 | safety_stop | `release::tests::discard_until_empty` |
| `w8m_rs_discard_cause` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:345 | safety_stop | `release::tests::discard_until_empty` |
| `w8m_rs_discard_clock` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:234 | safety_stop | `release::tests::discard_until_empty` |
| `w8m_rs_discard_close` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:345 | safety_stop | `release::tests::failed_proxy_terminal` |
| `w8m_rs_discard_empty` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:236 | safety_stop | `release::tests::discard_until_empty` |
| `w8m_rs_discard_failure` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:301 | safety_stop | `release::tests::failed_proxy_terminal` |
| `w8m_rs_discard_final` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:317 | treatment_validity | `release::tests::w8_a17_cutoff_before_close` |
| `w8m_rs_discard_final_error` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:317 | safety_stop | `release::tests::discard_until_empty` |
| `w8m_rs_discard_finish` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:300 | safety_stop | `release::tests::failed_proxy_terminal` |
| `w8m_rs_discard_inconsistent` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:331 | safety_stop | `release::tests::failed_proxy_terminal` |
| `w8m_rs_discard_interrupt` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:237 | safety_stop | `release::tests::discard_until_empty` |
| `w8m_rs_discard_overflow` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:235 | safety_stop | `release::tests::discard_until_empty` |
| `w8m_rs_discard_packets` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:238 | safety_stop | `release::tests::discard_until_empty` |
| `w8m_rs_discard_pending` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:312 | safety_stop | `release::tests::discard_until_empty` |
| `w8m_rs_discard_post_discard` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:321 | safety_stop | `release::tests::retained_revoked_discard` |
| `w8m_rs_discard_post_status` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:322 | safety_stop | `release::tests::retained_revoked_discard` |
| `w8m_rs_discard_post_terminal` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:344 | safety_stop | `release::tests::retained_revoked_discard` |
| `w8m_rs_discard_progress` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:313 | safety_stop | `release::tests::discard_until_empty` |
| `w8m_rs_discard_revoked` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:320 | safety_stop | `release::tests::retained_revoked_discard` |
| `w8m_rs_discard_status` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:318 | safety_stop | `release::tests::discard_until_empty` |
| `w8m_rs_discard_veto` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:301 | safety_stop | `release::tests::failed_proxy_terminal` |
| `w8m_rs_discard_withheld` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:311 | safety_stop | `release::tests::discard_until_empty` |
| `w8m_rs_discard_withheld_trip` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:301 | safety_stop | `release::tests::failed_proxy_terminal` |
| `w8m_rs_discard_write` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:342 | safety_stop | `release::tests::failed_proxy_terminal` |
| `w8m_rs_doc_max` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:349 | engineering_acceptance | `release::tests::publication_bytes_and_order` |
| `w8m_rs_doc_oversize` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:349 | engineering_acceptance | `release::tests::publication_bytes_and_order` |
| `w8m_rs_done_status` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:309 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_drain_bit` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:286 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_drain_deadline` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:308 | treatment_validity | `release::tests::pressure_capture` |
| `w8m_rs_drive_clock` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:299 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_drive_loss` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:282 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_emit_sequence` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:296 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_end_after_close` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:591 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_bound` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:593 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_count` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:595 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_grant` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:589 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_lower` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:593 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_output` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:597 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_positive` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:592 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_presence` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:592 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_release` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:594 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_role` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:594 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_run` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:594 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_stamp` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:594 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_through` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:596 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_time` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:590 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_end_upper` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:593 | engineering_acceptance | `release::tests::terminal_exclusivity` |
| `w8m_rs_entry_descriptor` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:229 | engineering_acceptance | `release::tests::media_entry_environment` |
| `w8m_rs_entry_environment` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:239 | engineering_acceptance | `release::tests::media_entry_environment` |
| `w8m_rs_entry_handoff` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:237 | engineering_acceptance | `release::tests::media_entry_environment` |
| `w8m_rs_entry_projection` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:231 | engineering_acceptance | `release::tests::media_entry_environment` |
| `w8m_rs_entry_qualification` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:238 | engineering_acceptance | `release::tests::media_entry_environment` |
| `w8m_rs_entry_root` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:234 | engineering_acceptance | `release::tests::media_entry_environment` |
| `w8m_rs_env_pipe` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:20 | safety_stop | `release::tests::media_entry_environment` |
| `w8m_rs_env_process` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:19 | safety_stop | `release::tests::media_entry_environment` |
| `w8m_rs_extension_staged` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:393 | engineering_acceptance | `release::tests::extension_before_application` |
| `w8m_rs_extension_withheld` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:393 | engineering_acceptance | `release::tests::extension_before_application` |
| `w8m_rs_facts_arm` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:339 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_attempted` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:340 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_bytes` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:340 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_discarded` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:342 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_eagain` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:341 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_emission` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:338 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_finish` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:339 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_granted_sends_after_t0` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:341 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_lost` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:341 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_persisted` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:340 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_process` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:339 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_role` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:338 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_rows` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:340 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_run` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:338 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_shards` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:340 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_start` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:339 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_status` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:342 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_stop` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:339 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_through` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:339 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_truncated` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:341 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_facts_version` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:338 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_fault_clock` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:25 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_fault_end` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:328 | treatment_validity | `release::tests::fence_faults_after_release` |
| `w8m_rs_fault_reason` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:25 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_fault_role` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:25 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_fault_run` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:24 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_fault_version` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:24 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_fd_decimal` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:32 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_fd_fifo` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:46 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_fd_flags` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:45 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_fd_low` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:32 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_fd_nonblock` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:45 | safety_stop | `release::tests::w8_b06_environment` |
| `w8m_rs_fd_pipe` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:32 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_fd_same` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:32 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_fd_write` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:45 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_fence_clock` | W8 | skew-moq-spike/src/bin/i2_proxy/link.rs:220 | safety_stop | `release::tests::fence_at_each_media_send` |
| `w8m_rs_fence_drain` | W8 | skew-moq-spike/src/bin/i2_proxy/link.rs:220 | safety_stop | `release::tests::fence_at_each_media_send` |
| `w8m_rs_fence_drive` | W8 | skew-moq-spike/src/bin/i2_proxy/link.rs:172 | safety_stop | `release::tests::fence_at_each_media_send` |
| `w8m_rs_fence_media` | W8 | skew-moq-spike/src/bin/i2_proxy/link.rs:220 | safety_stop | `release::tests::fence_at_each_media_send` |
| `w8m_rs_fence_send` | W8 | skew-moq-spike/src/bin/i2_proxy/link.rs:220 | safety_stop | `release::tests::fence_at_each_media_send` |
| `w8m_rs_fence_stop` | W8 | skew-moq-spike/src/bin/i2_proxy/link.rs:220 | safety_stop | `release::tests::fence_at_each_media_send` |
| `w8m_rs_fence_w6` | W8 | skew-moq-spike/src/bin/i2_proxy/link.rs:220 | safety_stop | `release::tests::fence_at_each_media_send` |
| `w8m_rs_final_disposal_count` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:561 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_final_disposals` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:561 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_final_prior` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:565 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_final_reference` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:562 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_final_settle` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:564 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_finish_deadline` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:336 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_finish_drops` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:336 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_finish_early` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:336 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_finish_identity` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:335 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_finish_late` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:336 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_finish_lower` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:336 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_finish_upper` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:336 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_gauge_at` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:429 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_gauge_error` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:430 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_gauge_high` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:429 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_gauge_join` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:441 | safety_stop | `i2_glue::tests::gauge_stop_and_panic` |
| `w8m_rs_gauge_loss` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:432 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_gauge_lost` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:429 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_gauge_panic` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:441 | safety_stop | `i2_glue::tests::gauge_stop_and_panic` |
| `w8m_rs_gauge_peak` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:429 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_gauge_propagate` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:722 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_gauge_readback` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:544 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_gauge_replace` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:430 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_gauge_role` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:429 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_gauge_stop` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:440 | safety_stop | `i2_glue::tests::gauge_stop_and_panic` |
| `w8m_rs_gauge_trip` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:431 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_generation_arm` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:260 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_generation_clock` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:260 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_generation_count` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:582 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_generation_gap` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:581 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_generation_index` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:581 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_generation_max` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:583 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_generation_media` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:580 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_generation_note` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:91 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_generation_only` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:577 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_generation_present` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:592 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_generation_qualified` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:261 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_generation_recorder` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:261 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_generation_resource` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:261 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_generation_zero` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:580 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_grant_before` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:285 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_grant_bit` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:284 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_handoff_arm` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:202 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_attempt` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:198 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_block` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:202 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_deadline` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:205 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_first` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:207 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_fixture` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:202 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_keys` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:199 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_manifest` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:199 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_manifest_slot` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:202 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_number` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:201 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_readback` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:204 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_request` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:204 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_retry` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:207 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_root` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:206 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_run_hex` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:200 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_run_length` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:200 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_slot_profile` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:203 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_speed` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:203 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_version` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:201 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handoff_wall` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:205 | treatment_validity | `release::tests::suite_retry_fields` |
| `w8m_rs_handshake_accept` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:617 | safety_stop | `i2_glue::tests::cancelled_endpoint_child` |
| `w8m_rs_handshake_before_poll` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:632 | safety_stop | `i2_glue::tests::cancelled_endpoint_child` |
| `w8m_rs_handshake_client_check` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:638 | safety_stop | `i2_glue::tests::reject_ephemeral_peer` |
| `w8m_rs_handshake_client_refusal` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:638 | safety_stop | `i2_glue::tests::reject_ephemeral_peer` |
| `w8m_rs_handshake_count` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:633 | safety_stop | `i2_glue::tests::cancelled_endpoint_child` |
| `w8m_rs_handshake_listen` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:613 | safety_stop | `i2_glue::tests::cancelled_endpoint_child` |
| `w8m_rs_handshake_observer` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:633 | safety_stop | `i2_glue::tests::cancelled_endpoint_child` |
| `w8m_rs_handshake_open` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:601 | safety_stop | `i2_glue::tests::cancelled_endpoint_child` |
| `w8m_rs_handshake_peers` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:616 | safety_stop | `i2_glue::tests::cancelled_endpoint_child` |
| `w8m_rs_handshake_relay` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:612 | safety_stop | `i2_glue::tests::cancelled_endpoint_child` |
| `w8m_rs_handshake_resource` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:604 | safety_stop | `i2_glue::tests::cancelled_endpoint_child` |
| `w8m_rs_handshake_server_check` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:625 | safety_stop | `i2_glue::tests::reject_ephemeral_peer` |
| `w8m_rs_handshake_server_inventory` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:620 | safety_stop | `i2_glue::tests::reject_ephemeral_peer` |
| `w8m_rs_handshake_server_refusal` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:625 | safety_stop | `i2_glue::tests::reject_ephemeral_peer` |
| `w8m_rs_handshake_setup` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:655 | safety_stop | `i2_glue::tests::cancelled_endpoint_child` |
| `w8m_rs_handshake_url` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:630 | safety_stop | `i2_glue::tests::cancelled_endpoint_child` |
| `w8m_rs_health_published` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:69 | treatment_validity | `release::tests::post_grant_inhibit` |
| `w8m_rs_interval_count` | W8 | skew-moq-spike/src/bin/i2_proxy/release/joined.rs:23 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_diagnostic` | W8 | skew-moq-spike/src/bin/i2_proxy/release/joined.rs:120 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_drive` | W8 | skew-moq-spike/src/bin/i2_proxy/release/joined.rs:119 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_duration` | W8 | skew-moq-spike/src/bin/i2_proxy/release/joined.rs:121 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_end` | W8 | skew-moq-spike/src/bin/i2_proxy/release/joined.rs:21 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_endpoint` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:64 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_error` | W8 | skew-moq-spike/src/bin/i2_proxy/release/joined.rs:122 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_events` | W8 | skew-moq-spike/src/bin/i2_proxy/release/joined.rs:121 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_gap` | W8 | skew-moq-spike/src/bin/i2_proxy/release/joined.rs:19 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_heartbeat` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:64 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_larger` | W8 | skew-moq-spike/src/bin/i2_proxy/release/joined.rs:20 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_peak` | W8 | skew-moq-spike/src/bin/i2_proxy/release/joined.rs:20 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_result` | W8 | skew-moq-spike/src/bin/i2_proxy/release/joined.rs:125 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_tie` | W8 | skew-moq-spike/src/bin/i2_proxy/release/joined.rs:20 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_interval_timestamp` | W8 | skew-moq-spike/src/bin/i2_proxy/release/joined.rs:121 | engineering_acceptance | `release::joined::max_over_ordered_intervals` |
| `w8m_rs_journal_take` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:723 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_late_join` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:528 | safety_stop | `i2_glue::tests::late_prepare_seals_and_joins` |
| `w8m_rs_late_preparation` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:524 | safety_stop | `i2_glue::tests::late_prepare_seals_and_joins` |
| `w8m_rs_late_seal` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:530 | safety_stop | `i2_glue::tests::late_prepare_seals_and_joins` |
| `w8m_rs_late_status` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:530 | safety_stop | `i2_glue::tests::late_prepare_seals_and_joins` |
| `w8m_rs_link_error` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:358 | engineering_acceptance | `release::tests::publication_bytes_and_order` |
| `w8m_rs_link_ready` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:262 | treatment_validity | `release::tests::forward_after_release` |
| `w8m_rs_main_route` | W8 | skew-moq-spike/src/bin/i2_proxy/main.rs:20 | engineering_acceptance | `release::tests::proxy_main_refuses_without_descriptor` |
| `w8m_rs_media_drain` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:265 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_native_before_loss` | W8 | moq-transport/src/i1/record.rs:61 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_budget_call` | W8 | moq-transport/src/i1/record.rs:82 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_callback` | W8 | moq-transport/src/i1/record.rs:296 | safety_stop | `i1::record::loss_checks::seal_sync_failure` |
| `w8m_rs_native_cap` | W8 | moq-transport/src/i1/record.rs:71 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_clock` | W8 | moq-transport/src/i1/record.rs:71 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_closed` | W8 | moq-transport/src/i1/record.rs:71 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_dir_sync` | W8 | moq-transport/src/i1/record.rs:295 | safety_stop | `i1::record::loss_checks::seal_sync_failure` |
| `w8m_rs_native_first` | W8 | moq-transport/src/i1/record.rs:191 | safety_stop | `i1::record::loss_checks::native_and_legacy_callbacks` |
| `w8m_rs_native_first_at` | W8 | moq-transport/src/i1/record.rs:62 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_first_cause` | W8 | moq-transport/src/i1/record.rs:62 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_first_role` | W8 | moq-transport/src/i1/record.rs:62 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_first_seq` | W8 | moq-transport/src/i1/record.rs:62 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_legacy` | W8 | moq-transport/src/i1/record.rs:199 | safety_stop | `i1::record::loss_checks::native_and_legacy_callbacks` |
| `w8m_rs_native_legacy_stop` | W8 | moq-transport/src/i1/record.rs:199 | safety_stop | `i1::record::loss_checks::native_and_legacy_callbacks` |
| `w8m_rs_native_lost_at` | W8 | moq-transport/src/i1/record.rs:193 | safety_stop | `i1::record::loss_checks::native_and_legacy_callbacks` |
| `w8m_rs_native_only` | W8 | moq-transport/src/i1/record.rs:183 | safety_stop | `i1::record::loss_checks::native_and_legacy_callbacks` |
| `w8m_rs_native_producer_failure` | W8 | moq-transport/src/i1/record.rs:197 | safety_stop | `i1::record::loss_checks::native_and_legacy_callbacks` |
| `w8m_rs_native_queue_call` | W8 | moq-transport/src/i1/record.rs:92 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_quota_call` | W8 | moq-transport/src/i1/record.rs:72 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_retain` | W8 | moq-transport/src/i1/record.rs:184 | safety_stop | `i1::record::loss_checks::native_and_legacy_callbacks` |
| `w8m_rs_native_retained_error` | W8 | moq-transport/src/i1/record.rs:297 | safety_stop | `i1::record::loss_checks::seal_sync_failure` |
| `w8m_rs_native_retained_failed` | W8 | moq-transport/src/i1/record.rs:296 | safety_stop | `i1::record::loss_checks::seal_sync_failure` |
| `w8m_rs_native_schema` | W8 | moq-transport/src/i1/record.rs:71 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_seal_length` | W8 | moq-transport/src/i1/record.rs:293 | safety_stop | `i1::record::loss_checks::seal_sync_failure` |
| `w8m_rs_native_seal_result` | W8 | moq-transport/src/i1/record.rs:294 | safety_stop | `i1::record::loss_checks::seal_sync_failure` |
| `w8m_rs_native_seal_sync` | W8 | moq-transport/src/i1/record.rs:293 | safety_stop | `i1::record::loss_checks::seal_sync_failure` |
| `w8m_rs_native_seal_write` | W8 | moq-transport/src/i1/record.rs:292 | safety_stop | `i1::record::loss_checks::seal_sync_failure` |
| `w8m_rs_native_sticky` | W8 | moq-transport/src/i1/record.rs:70 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_width_call` | W8 | moq-transport/src/i1/record.rs:85 | safety_stop | `i1::record::loss_checks::first_loss_callback` |
| `w8m_rs_native_writer_copy` | W8 | moq-transport/src/i1/record.rs:186 | safety_stop | `i1::record::loss_checks::writer_error_without_next_producer` |
| `w8m_rs_native_writer_guard` | W8 | moq-transport/src/i1/record.rs:206 | safety_stop | `i1::record::loss_checks::writer_error_without_next_producer` |
| `w8m_rs_native_writer_i2` | W8 | moq-transport/src/i1/record.rs:207 | safety_stop | `i1::record::loss_checks::writer_error_without_next_producer` |
| `w8m_rs_native_writer_success` | W8 | moq-transport/src/i1/record.rs:225 | safety_stop | `i1::record::loss_checks::writer_error_without_next_producer` |
| `w8m_rs_native_writer_unwind` | W8 | moq-transport/src/i1/record.rs:207 | safety_stop | `i1::record::loss_checks::writer_error_without_next_producer` |
| `w8m_rs_observation_id` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:502 | engineering_acceptance | `release::tests::published_decision_required` |
| `w8m_rs_observation_stamp` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:502 | engineering_acceptance | `release::tests::published_decision_required` |
| `w8m_rs_observe_decision` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:501 | engineering_acceptance | `release::tests::published_decision_required` |
| `w8m_rs_observe_equal` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:500 | engineering_acceptance | `release::tests::published_decision_required` |
| `w8m_rs_owner_cancel` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:694 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_cancelled` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:714 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_clean` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:713 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_close` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:400 | treatment_validity | `i2_glue::tests::relay_owner_dispatches_coverage` |
| `w8m_rs_owner_coverage` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:645 | treatment_validity | `i2_glue::tests::relay_owner_dispatches_coverage` |
| `w8m_rs_owner_cut` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:691 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_dispose` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:710 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_drop` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:699 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_endpoint` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:697 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_finish` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:649 | treatment_validity | `i2_glue::tests::relay_owner_dispatches_coverage` |
| `w8m_rs_owner_finish_branch` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:688 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_generated` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:648 | treatment_validity | `i2_glue::tests::relay_owner_dispatches_coverage` |
| `w8m_rs_owner_inventory` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:686 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_produce` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:646 | treatment_validity | `i2_glue::tests::relay_owner_dispatches_coverage` |
| `w8m_rs_owner_remaining` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:706 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_retained` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:707 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_return` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:401 | treatment_validity | `i2_glue::tests::relay_owner_dispatches_coverage` |
| `w8m_rs_owner_run` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:399 | treatment_validity | `i2_glue::tests::relay_owner_dispatches_coverage` |
| `w8m_rs_owner_sessions` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:714 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_settle` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:713 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_sink` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:711 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_success` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:400 | treatment_validity | `i2_glue::tests::relay_owner_dispatches_coverage` |
| `w8m_rs_owner_take` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:687 | safety_stop | `i2_glue::tests::endpoint_shutdown_and_disposal` |
| `w8m_rs_owner_task_result` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:453 | safety_stop | `integrated::tests::setup_task_panic` |
| `w8m_rs_owner_through` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:648 | treatment_validity | `i2_glue::tests::relay_owner_dispatches_coverage` |
| `w8m_rs_owner_weak` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:650 | safety_stop | `integrated::tests::cancelled_monitor_panic` |
| `w8m_rs_panic_cleanup` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:182 | engineering_acceptance | `release::tests::w8_a15_panic_after_observation` |
| `w8m_rs_pj_admit` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:165 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_attempted` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:110 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_aux_ceiling` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:52 | safety_stop | `journal::tests::writer_reserve_and_marker` |
| `w8m_rs_pj_aux_exclusive` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:53 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_aux_failed` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:51 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_aux_over` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:52 | safety_stop | `journal::tests::writer_reserve_and_marker` |
| `w8m_rs_pj_aux_reserved` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:51 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_aux_sync` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:55 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_aux_write` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:54 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_bound` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:123 | safety_stop | `journal::tests::unwritable_guard_pipe` |
| `w8m_rs_pj_break` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:158 | safety_stop | `journal::tests::writer_loss_without_next_offer` |
| `w8m_rs_pj_budget` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:13 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_bytes` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:81 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_consume` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:158 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_consumer_trip` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:153 | safety_stop | `journal::tests::writer_loss_without_next_offer` |
| `w8m_rs_pj_dequeue` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:157 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_durable` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:63 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_equal` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:104 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_failed` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:91 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_failure_sync` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:93 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_fallback` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:119 | safety_stop | `journal::tests::unwritable_guard_pipe` |
| `w8m_rs_pj_fresh` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:35 | safety_stop | `journal::tests::writer_reserve_and_marker` |
| `w8m_rs_pj_full` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:123 | safety_stop | `journal::tests::unwritable_guard_pipe` |
| `w8m_rs_pj_initial_bytes` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:45 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_initial_failed` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:46 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_initial_rows` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:45 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_initial_shards` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:46 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_initial_written` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:46 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_loss_name` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:113 | safety_stop | `journal::tests::unwritable_guard_pipe` |
| `w8m_rs_pj_loss_run` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:111 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_loss_stamp` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:111 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_lower` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:34 | safety_stop | `journal::tests::writer_reserve_and_marker` |
| `w8m_rs_pj_lower_next` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:34 | safety_stop | `journal::tests::writer_reserve_and_marker` |
| `w8m_rs_pj_marker_handle` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:113 | safety_stop | `journal::tests::writer_reserve_and_marker` |
| `w8m_rs_pj_marker_write` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:114 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_media_budget` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:36 | safety_stop | `journal::tests::writer_reserve_and_marker` |
| `w8m_rs_pj_once` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:89 | safety_stop | `journal::tests::writer_reserve_and_marker` |
| `w8m_rs_pj_order` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:158 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_oversize` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:34 | safety_stop | `journal::tests::writer_reserve_and_marker` |
| `w8m_rs_pj_packing` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:144 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_panic_trip` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:174 | safety_stop | `journal::tests::proxy_writer_panic` |
| `w8m_rs_pj_pipe` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:122 | safety_stop | `journal::tests::unwritable_guard_pipe` |
| `w8m_rs_pj_prefix` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:105 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_producer_trip` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:90 | safety_stop | `journal::tests::writer_loss_without_next_offer` |
| `w8m_rs_pj_queue` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:152 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_queue_full` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:165 | safety_stop | `journal::tests::w8_b07_stalled_writer` |
| `w8m_rs_pj_queued` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:165 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_refuse` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:126 | safety_stop | `journal::tests::unwritable_guard_pipe` |
| `w8m_rs_pj_reserve` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:15 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_row_total` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:128 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_seal` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:177 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_seal_bytes` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:129 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_seal_loss` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:106 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_seal_rows` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:129 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_seal_shards` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:129 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_seal_trip` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:108 | safety_stop | `journal::tests::unwritable_guard_pipe` |
| `w8m_rs_pj_shards` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:77 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_signal` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:172 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_spawn_before` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:156 | safety_stop | `journal::tests::proxy_writer_panic` |
| `w8m_rs_pj_stage_cap` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:41 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_stage_path` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:41 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_pj_stall_result` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:167 | safety_stop | `journal::tests::w8_b07_stalled_writer` |
| `w8m_rs_pj_stall_trip` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:166 | safety_stop | `journal::tests::w8_b07_stalled_writer` |
| `w8m_rs_pj_sticky` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:68 | safety_stop | `journal::tests::writer_reserve_and_marker` |
| `w8m_rs_pj_sync_durable` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:109 | safety_stop | `journal::tests::w8_b06_double_loss` |
| `w8m_rs_pj_sync_ok` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:104 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_upper` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:34 | safety_stop | `journal::tests::writer_reserve_and_marker` |
| `w8m_rs_pj_write` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:123 | safety_stop | `journal::tests::unwritable_guard_pipe` |
| `w8m_rs_pj_write_row` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:79 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_writer_ok` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:104 | safety_stop | `journal::tests::ordered_join_and_prefix` |
| `w8m_rs_pj_written` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:82 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8m_rs_prefix_fast` | W8 | skew-moq-spike/src/bin/i1_role/integrated/tests.rs:233 | engineering_acceptance | `integrated::tests::w8_prefix_viewer_admissions` |
| `w8m_rs_prefix_gradual` | W8 | skew-moq-spike/src/bin/i1_role/integrated/tests.rs:234 | engineering_acceptance | `integrated::tests::w8_prefix_viewer_admissions` |
| `w8m_rs_prefix_slow` | W8 | skew-moq-spike/src/bin/i1_role/integrated/tests.rs:233 | engineering_acceptance | `integrated::tests::w8_prefix_viewer_admissions` |
| `w8m_rs_prefix_three` | W8 | skew-moq-spike/src/bin/i1_role/integrated/tests.rs:234 | engineering_acceptance | `integrated::tests::w8_prefix_viewer_admissions` |
| `w8m_rs_pressure_drain` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:265 | treatment_validity | `release::tests::pressure_capture` |
| `w8m_rs_process_alphabet` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:28 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_process_length` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:28 | safety_stop | `release::tests::loss_pipe_identity` |
| `w8m_rs_proof_after` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:85 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_current` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:88 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_early` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:88 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_emit` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:92 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_future` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:88 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_i` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:89 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_inclusive` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:88 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_j` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:90 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_join` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:83 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_kind` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:89 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_last_viewer` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:82 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_picture` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:82 | treatment_validity | `integrated::tests::last_anchor_picture` |
| `w8m_rs_proof_post` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:85 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_raw` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:90 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_return` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:93 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_session` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:89 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_through` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:90 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_ticks` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:90 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_time` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:84 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_v` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:89 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_proof_viewer` | W8 | skew-moq-spike/src/bin/i1_role/integrated/coverage.rs:82 | treatment_validity | `integrated::tests::owner_anchor_route` |
| `w8m_rs_reader_arm` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:290 | treatment_validity | `integrated::tests::all_arms` |
| `w8m_rs_reader_start` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:292 | treatment_validity | `integrated::tests::all_arms` |
| `w8m_rs_reader_stop` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:295 | treatment_validity | `integrated::tests::all_arms` |
| `w8m_rs_reader_tier` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:290 | treatment_validity | `integrated::tests::all_arms` |
| `w8m_rs_record_origin` | W8 | skew-moq-spike/src/bin/i2_proxy/link.rs:180 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_retain_hash` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:515 | engineering_acceptance | `release::tests::published_decision_required` |
| `w8m_rs_retain_observed` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:515 | engineering_acceptance | `release::tests::published_decision_required` |
| `w8m_rs_reuse_run` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:249 | treatment_validity | `release::tests::pressure_capture` |
| `w8m_rs_runtime_elapsed` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:703 | safety_stop | `i2_glue::tests::w8_a16_runtime_stall` |
| `w8m_rs_runtime_join` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:702 | safety_stop | `i2_glue::tests::w8_a16_runtime_stall` |
| `w8m_rs_runtime_stall` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:704 | safety_stop | `i2_glue::tests::w8_a16_runtime_stall` |
| `w8m_rs_schedule_census` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:408 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_clock` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:412 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_empty` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:411 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_horizon` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:407 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_indices` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:413 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_kind` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:412 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_limit` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:413 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_picture` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:410 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_relay` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:409 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_result` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:414 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_slot` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:413 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_t0` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:413 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_tick` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:410 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_version` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:412 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_schedule_viewer` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:410 | treatment_validity | `integrated::tests::schedule_duplicate_or_gap` |
| `w8m_rs_seal_canonical` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:589 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_seal_counts` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:302 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_seal_failure` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:594 | safety_stop | `i2_glue::tests::w8_b02_failed_completion` |
| `w8m_rs_seal_ok` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:724 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_seal_path` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:586 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_seal_propagate` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:726 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_seal_read` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:587 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_seal_retained` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:581 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_seal_role` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:589 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_seal_self_digest` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:588 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_seal_shared` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:727 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_seal_stored` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:588 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_send_equal` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:292 | treatment_validity | `release::tests::w8_a14_delayed_setup_send` |
| `w8m_rs_sender_before` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:139 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_sender_canonical` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:127 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_sender_early` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:136 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_sender_first` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:139 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_sender_future` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:139 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_sender_generated` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:134 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_sender_last` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:139 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_sender_late` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:136 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_sender_lower` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:136 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_sender_release` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:133 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_sender_role` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:133 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_sender_run` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:133 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_sender_stamp` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:137 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_sender_upper` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:136 | treatment_validity | `release::tests::sender_identity_time` |
| `w8m_rs_serve_arm` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:255 | treatment_validity | `release::tests::proxy_entry_finish_route` |
| `w8m_rs_serve_drop` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:259 | treatment_validity | `release::tests::proxy_entry_finish_route` |
| `w8m_rs_serve_finish` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:258 | treatment_validity | `release::tests::proxy_entry_finish_route` |
| `w8m_rs_serve_forward` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:257 | treatment_validity | `release::tests::proxy_entry_finish_route` |
| `w8m_rs_serve_result` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:260 | treatment_validity | `release::tests::proxy_entry_finish_route` |
| `w8m_rs_serve_success` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:247 | treatment_validity | `release::tests::proxy_entry_finish_route` |
| `w8m_rs_settings` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:255 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_settle_call` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:289 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_settle_emit` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:290 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_settle_prior` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:291 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_settle_status` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:290 | safety_stop | `integrated::tests::endpoint_disposal_before_quiet` |
| `w8m_rs_settlement_before_quiet` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:74 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_cutoff` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:79 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_drain` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:75 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_drain_time` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:91 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_drops` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:82 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_end` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:101 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_errors` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:82 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_exclusive` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:74 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_final` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:80 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_last` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:102 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_name` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:74 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_overflow` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:82 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_peer` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:90 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_peers` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:103 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_quiescent` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:73 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_short` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:82 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_snapshot` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:71 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_stopped` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:82 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_t0` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:91 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_timestamp` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:72 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_watchdog` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:76 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_settlement_windows` | W8 | skew-moq-spike/src/bin/i1_role/network.rs:81 | safety_stop | `integrated::tests::settlement_after_disposal` |
| `w8m_rs_setup_abort` | W8 | moq-transport/src/i1/fanout.rs:411 | safety_stop | `integrated::tests::setup_task_panic` |
| `w8m_rs_setup_active` | W8 | moq-transport/src/i1/fanout.rs:417 | safety_stop | `integrated::tests::setup_task_panic` |
| `w8m_rs_setup_at` | W8 | moq-transport/src/i1/fanout.rs:418 | safety_stop | `integrated::tests::setup_task_panic` |
| `w8m_rs_setup_balance` | W8 | moq-transport/src/i1/fanout.rs:419 | safety_stop | `integrated::tests::setup_task_panic` |
| `w8m_rs_setup_before_poll` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:568 | safety_stop | `i2_glue::tests::cancelled_handshake_inventory` |
| `w8m_rs_setup_cancel_result` | W8 | moq-transport/src/i1/fanout.rs:414 | safety_stop | `integrated::tests::setup_task_panic` |
| `w8m_rs_setup_cause` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:569 | safety_stop | `i2_glue::tests::cancelled_handshake_inventory` |
| `w8m_rs_setup_collect` | W8 | moq-transport/src/i1/fanout.rs:413 | safety_stop | `integrated::tests::setup_task_panic` |
| `w8m_rs_setup_deadline` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:325 | engineering_acceptance | `release::tests::setup_stop_identity` |
| `w8m_rs_setup_error` | W8 | moq-transport/src/i1/fanout.rs:419 | safety_stop | `integrated::tests::setup_task_panic` |
| `w8m_rs_setup_identity` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:320 | engineering_acceptance | `release::tests::setup_stop_identity` |
| `w8m_rs_setup_inhibit` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:323 | engineering_acceptance | `release::tests::setup_stop_identity` |
| `w8m_rs_setup_join` | W8 | moq-transport/src/i1/fanout.rs:417 | safety_stop | `integrated::tests::setup_task_panic` |
| `w8m_rs_setup_late` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:325 | engineering_acceptance | `release::tests::setup_stop_identity` |
| `w8m_rs_setup_leases` | W8 | moq-transport/src/i1/fanout.rs:417 | safety_stop | `integrated::tests::setup_task_panic` |
| `w8m_rs_setup_name` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:321 | engineering_acceptance | `release::tests::setup_stop_identity` |
| `w8m_rs_setup_panic` | W8 | moq-transport/src/i1/fanout.rs:414 | safety_stop | `integrated::tests::setup_task_panic` |
| `w8m_rs_setup_panic_witness` | W8 | moq-transport/src/i1/fanout.rs:418 | safety_stop | `integrated::tests::setup_task_panic` |
| `w8m_rs_setup_poll` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:573 | safety_stop | `i2_glue::tests::cancelled_handshake_inventory` |
| `w8m_rs_setup_published` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:320 | engineering_acceptance | `release::tests::setup_stop_identity` |
| `w8m_rs_setup_retry` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:574 | safety_stop | `i2_glue::tests::cancelled_handshake_inventory` |
| `w8m_rs_setup_safety` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:324 | engineering_acceptance | `release::tests::setup_stop_identity` |
| `w8m_rs_setup_stamp` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:319 | engineering_acceptance | `release::tests::setup_stop_identity` |
| `w8m_rs_setup_stop_error` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:568 | safety_stop | `i2_glue::tests::cancelled_handshake_inventory` |
| `w8m_rs_setup_withheld` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:316 | engineering_acceptance | `release::tests::setup_stop_identity` |
| `w8m_rs_shutdown_both` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:215 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_cause` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:224 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_count` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:227 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_end` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:211 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_equal` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:225 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_late` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:225 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_missing` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:221 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_observed` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:210 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_ready` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:215 | treatment_validity | `release::tests::w8_a17_sender_fences` |
| `w8m_rs_shutdown_relay` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:207 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_release` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:227 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_role` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:226 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_run` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:226 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_time` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:225 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_unstarted` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:209 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_shutdown_viewer` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:207 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_socket_final_clock` | W8 | skew-moq-spike/src/bin/i2_proxy/socket.rs:88 | treatment_validity | `release::tests::proxy_entry_finish_route` |
| `w8m_rs_socket_final_drops` | W8 | skew-moq-spike/src/bin/i2_proxy/socket.rs:87 | treatment_validity | `release::tests::proxy_entry_finish_route` |
| `w8m_rs_socket_final_inode` | W8 | skew-moq-spike/src/bin/i2_proxy/socket.rs:87 | treatment_validity | `release::tests::proxy_socket_readback` |
| `w8m_rs_stage_bytes` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:352 | engineering_acceptance | `release::tests::publication_bytes_and_order` |
| `w8m_rs_stage_cleanup` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:357 | engineering_acceptance | `release::tests::publication_bytes_and_order` |
| `w8m_rs_stage_exclusive` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:351 | engineering_acceptance | `release::tests::publication_bytes_and_order` |
| `w8m_rs_stage_mode` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:351 | engineering_acceptance | `release::tests::publication_bytes_and_order` |
| `w8m_rs_stage_path` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:350 | engineering_acceptance | `release::tests::publication_bytes_and_order` |
| `w8m_rs_start_ack` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:555 | treatment_validity | `release::tests::w8_a01_start_evidence` |
| `w8m_rs_start_epoch` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:335 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_start_grants` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:566 | engineering_acceptance | `release::tests::start_identity_and_health` |
| `w8m_rs_start_health` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:567 | engineering_acceptance | `release::tests::start_identity_and_health` |
| `w8m_rs_start_inode` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:546 | engineering_acceptance | `release::tests::start_identity_and_health` |
| `w8m_rs_start_observed` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:553 | engineering_acceptance | `release::tests::start_identity_and_health` |
| `w8m_rs_start_request` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:555 | treatment_validity | `release::tests::w8_a01_start_evidence` |
| `w8m_rs_start_stray_ack` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:558 | engineering_acceptance | `release::tests::start_identity_and_health` |
| `w8m_rs_start_stray_request` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:557 | engineering_acceptance | `release::tests::start_identity_and_health` |
| `w8m_rs_stop_clock` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:334 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_sub_admission_sum` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:5 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_admission_ticks` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:5 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_admitted` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:12 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_count` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:18 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_logical` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:14 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_picture` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:18 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_receipt_initial` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:4 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_receipt_ticks` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:4 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_receipt_viewer` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:4 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_special` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:11 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_sub_key` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:11 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_subscribe` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:11 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_validation_viewer` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:3 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_viewer` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:14 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sub_zero` | W8 | skew-moq-spike/src/bin/i1_role/integrated/prefix_checks.rs:8 | engineering_acceptance | `integrated::tests::observed_prefix_by_viewer` |
| `w8m_rs_sync_error` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:355 | engineering_acceptance | `release::tests::publication_bytes_and_order` |
| `w8m_rs_through_start` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:335 | treatment_validity | `release::tests::capture_arm_and_cutoff_errors` |
| `w8m_rs_udp_advance` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:108 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_ample` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:67 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_arity` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:49 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_arm_a` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:269 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_arm_b` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:269 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_arm_first` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:135 | engineering_acceptance | `production_socket_factory` |
| `w8m_rs_udp_arm_p` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:269 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_arm_proxy` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:135 | engineering_acceptance | `production_socket_factory` |
| `w8m_rs_udp_arm_second` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:135 | engineering_acceptance | `production_socket_factory` |
| `w8m_rs_udp_attempt` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:63 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_attempt_manifest` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:77 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_attempt_match` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:77 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_attempt_number` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:78 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_attempt_range` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:75 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_attempt_run` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:78 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_attempt_slot` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:78 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_basename` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:59 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_binding` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:62 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_binding_attempt` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:86 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_binding_end` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:88 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_binding_match` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:86 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_binding_permission` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:86 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_binding_pin` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:86 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_binding_previous` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:87 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_binding_root` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:88 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_binding_start` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:88 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_buffer` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:87 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_canonical` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:35 | engineering_acceptance | `release::udp::request_tests::control_identity_and_width` |
| `w8m_rs_udp_checked` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:81 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_checked_clock` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:161 | engineering_acceptance | `release::udp::request_tests::failure_before_next_offer` |
| `w8m_rs_udp_checked_data` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:165 | engineering_acceptance | `release::udp::request_tests::failure_before_next_offer` |
| `w8m_rs_udp_checked_file` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:102 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_checked_index` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:170 | engineering_acceptance | `release::udp::request_tests::failure_before_next_offer` |
| `w8m_rs_udp_checked_read` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:169 | engineering_acceptance | `release::udp::request_tests::failure_before_next_offer` |
| `w8m_rs_udp_checked_send` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:164 | engineering_acceptance | `release::udp::request_tests::failure_before_next_offer` |
| `w8m_rs_udp_checked_side` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:165 | engineering_acceptance | `release::udp::request_tests::failure_before_next_offer` |
| `w8m_rs_udp_clock` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:113 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_close_writer` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:239 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_collect_deadline` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:221 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_combined` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:258 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_creation` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:183 | engineering_acceptance | `release::udp::request_tests::ordered_observation_files` |
| `w8m_rs_udp_current` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:58 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_cursor` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:104 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_cursor_intent` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:105 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_cursor_start` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:105 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_cursor_started` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:105 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_deadline_arg` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:57 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_decimal` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:58 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_dispatch` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:227 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_done` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:244 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_drive_result` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:261 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_empty` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:59 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_empty_emit` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:270 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_encoded_print` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:272 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_endpoint_empty` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:263 | engineering_acceptance | `tests::udp_tests::udp_refuses_partial_outputs` |
| `w8m_rs_udp_endpoint_finishes` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:233 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_endpoint_join` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:247 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_enqueue` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:238 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_entry_request` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:190 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_epoch` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:193 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_epoch_before` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:194 | engineering_acceptance | `tests::udp_tests::udp_epoch_boundary` |
| `w8m_rs_udp_epoch_equal` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:194 | engineering_acceptance | `tests::udp_tests::udp_epoch_boundary` |
| `w8m_rs_udp_event_evidence` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:93 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_event_kind` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:92 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_event_profile` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:92 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_event_protocol` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:93 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_event_stage` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:93 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_event_status` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:93 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_event_try` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:93 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_excess` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:226 | engineering_acceptance | `tests::udp_tests::udp_refuses_partial_outputs` |
| `w8m_rs_udp_expired` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:58 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_failure_check` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:236 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_filename` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:183 | engineering_acceptance | `release::udp::request_tests::ordered_observation_files` |
| `w8m_rs_udp_finish_a` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:269 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_finish_b` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:269 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_finish_first` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:145 | engineering_acceptance | `production_socket_factory` |
| `w8m_rs_udp_finish_p` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:269 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_finish_second` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:145 | engineering_acceptance | `production_socket_factory` |
| `w8m_rs_udp_fixture` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:114 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_future` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:110 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_header_emit` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:266 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_header_run` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:115 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_id_name` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:112 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_id_slot` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:112 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_id_version` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:112 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_intent_file` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:98 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_intent_match` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:100 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_intent_stage` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:100 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_late_stage` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:264 | engineering_acceptance | `tests::udp_tests::udp_commit_requires_delivery` |
| `w8m_rs_udp_lead` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:26 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_lf` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:180 | engineering_acceptance | `release::udp::request_tests::ordered_observation_files` |
| `w8m_rs_udp_light` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:51 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_loss_emit` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:270 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_loss_run` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:255 | engineering_acceptance | `tests::udp_tests::udp_refuses_partial_outputs` |
| `w8m_rs_udp_manifest` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:115 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_manifest_hash` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:77 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_now_equal` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:110 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_number` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:73 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_number_one` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:75 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_number_two` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:75 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_observations` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:227 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_offers` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:27 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_open_first` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:133 | engineering_acceptance | `production_socket_factory` |
| `w8m_rs_udp_open_proxy` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:134 | engineering_acceptance | `production_socket_factory` |
| `w8m_rs_udp_open_second` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:133 | engineering_acceptance | `production_socket_factory` |
| `w8m_rs_udp_outcome` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:102 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_overflow` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:194 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_parent` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:60 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_parent_match` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:83 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_peak` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:54 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_permission_hash` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:84 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_pin` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:82 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_pin_emit` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:266 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_pin_return` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:116 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_plan_profile` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:195 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_plan_stage` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:195 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_preload` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:53 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_premature_fence` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:205 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_pressure` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:68 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_previous_case` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:85 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_previous_one` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:85 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_previous_two` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:85 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_process` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:192 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_process_emit` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:266 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_profile_key` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:64 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_protocol_hash` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:84 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_proxy_count` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:268 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_proxy_empty` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:262 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_proxy_finish` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:240 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_proxy_stop` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:241 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_reap` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:25 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_record_version` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:114 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_regular` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:30 | engineering_acceptance | `release::udp::request_tests::control_identity_and_width` |
| `w8m_rs_udp_requested` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:87 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_reservation` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:61 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_reservation_match` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:95 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_reserved_stages` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:96 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_reserved_status` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:95 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_returned` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:101 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_role` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:114 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_root` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:79 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_roster` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:23 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_route` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:226 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_row` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:179 | engineering_acceptance | `release::udp::request_tests::ordered_observation_files` |
| `w8m_rs_udp_row_order` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:177 | engineering_acceptance | `release::udp::request_tests::ordered_observation_files` |
| `w8m_rs_udp_run` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:74 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_run_digits` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:76 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_run_hex` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:76 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_run_letters` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:76 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_run_radix` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:116 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_run_size` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:75 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_rx_count` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:268 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_rx_route` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:225 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_saturated` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:52 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_save_error` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:257 | engineering_acceptance | `tests::udp_tests::udp_refuses_partial_outputs` |
| `w8m_rs_udp_save_rx` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:254 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_save_tx` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:254 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_seal_journal` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:255 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_service_check` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:237 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_service_deadline` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:235 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_service_start` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:235 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_service_stop` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:241 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_settings` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:199 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_settings_bytes` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:199 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_settings_sync` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:200 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_shards` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:175 | engineering_acceptance | `release::udp::request_tests::ordered_observation_files` |
| `w8m_rs_udp_size_equal` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:33 | engineering_acceptance | `release::udp::request_tests::control_identity_and_width` |
| `w8m_rs_udp_size_excess` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:33 | engineering_acceptance | `release::udp::request_tests::control_identity_and_width` |
| `w8m_rs_udp_slot` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:115 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_slot_arm` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:72 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_slot_block` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:72 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_slot_fixture` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:71 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_slot_manifest` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:72 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_slot_profile` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:71 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_slot_speed` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:72 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_slot_version` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:71 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_socket_plan` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:201 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_stamp` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:106 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_stamp_equal` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:107 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_stamp_high` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:107 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_stamp_low` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:107 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_start` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:80 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_start_check` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:264 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_start_emit` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:267 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_start_match` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:99 | engineering_acceptance | `release::udp::request_tests::binding_scope_and_retry` |
| `w8m_rs_udp_started_file` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:97 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_started_status` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:99 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_stdout` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:272 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_step` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:66 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_stop_emit` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:267 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_stop_read` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:251 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_take` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:32 | engineering_acceptance | `release::udp::request_tests::control_identity_and_width` |
| `w8m_rs_udp_through_after` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:264 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_through_check` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:264 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_through_emit` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:267 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_through_read` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:232 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_through_stop` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:264 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_truncation_emit` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:270 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_tx_count` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:268 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_tx_fence` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:222 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_tx_route` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:225 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_unstarted` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:94 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_validate` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:196 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_version` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:113 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_wall` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:24 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_watchdog` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:191 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_width` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:181 | engineering_acceptance | `release::udp::request_tests::ordered_observation_files` |
| `w8m_rs_udp_work` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:89 | engineering_acceptance | `release::udp::request_tests::work_cursor_and_spent_controls` |
| `w8m_rs_udp_work_return` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:116 | engineering_acceptance | `release::udp::request_tests::exact_request_and_header` |
| `w8m_rs_udp_worker_queue` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:206 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_write_error` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:272 | engineering_acceptance | `tests::udp_tests::udp_commit_requires_delivery` |
| `w8m_rs_udp_writer_failure` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:212 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_writer_join` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:248 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_writer_path` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:197 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_writer_sequence` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:212 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_udp_written` | W8 | skew-moq-spike/src/bin/i2_proxy/udp.rs:256 | engineering_acceptance | `tests::udp_tests::udp_output_and_return` |
| `w8m_rs_unstarted_continue` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:219 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_unstarted_equal` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:216 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_unstarted_late` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:216 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_unstarted_role` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:217 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_unstarted_run` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:217 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_unstarted_time` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:216 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_unstarted_version` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:217 | treatment_validity | `release::tests::sender_shutdown_matrix` |
| `w8m_rs_writer_encoded` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:67 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_writer_gauge_status` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:63 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_writer_lost` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:65 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_writer_ok` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:65 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_writer_peak` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:66 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_writer_retained_status` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:64 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_writer_slots` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:66 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_writer_start` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:271 | treatment_validity | `release::tests::capture_replay_fields` |
| `w8m_rs_writer_status` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:65 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8m_rs_writer_sync_loss` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:45 | safety_stop | `i2_glue::tests::w8_a01_sticky_before_gauge` |
| `w8m_rs_writer_trigger` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:55 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_writer_trip_copy` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:41 | safety_stop | `i2_glue::tests::w8_a01_sticky_before_gauge` |
| `w8m_rs_writer_trip_retained` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:48 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_writer_trip_state` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:56 | safety_stop | `i2_glue::tests::gauge_write_failure` |
| `w8m_rs_writer_watermark` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:63 | safety_stop | `i2_glue::tests::seal_readback_tamper` |
| `w8py_authority_consume_134` | W8 | i2/entry/authority.py:134 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_intent` |
| `w8py_authority_consume_134_1` | W8 | i2/entry/authority.py:134 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_intent` |
| `w8py_capture_assemble_32` | W8 | i2/link/capture.py:32 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_32_1` | W8 | i2/link/capture.py:32 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_32_2` | W8 | i2/link/capture.py:32 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_32_3` | W8 | i2/link/capture.py:32 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_32_4` | W8 | i2/link/capture.py:32 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_32_5` | W8 | i2/link/capture.py:32 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_33` | W8 | i2/link/capture.py:33 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_33_1` | W8 | i2/link/capture.py:33 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_33_2` | W8 | i2/link/capture.py:33 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_37` | W8 | i2/link/capture.py:37 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_38` | W8 | i2/link/capture.py:38 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_39` | W8 | i2/link/capture.py:39 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_44` | W8 | i2/link/capture.py:44 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_pinned_ceiling` |
| `w8py_capture_assemble_45` | W8 | i2/link/capture.py:45 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_46` | W8 | i2/link/capture.py:46 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_48` | W8 | i2/link/capture.py:48 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_51` | W8 | i2/link/capture.py:51 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_53` | W8 | i2/link/capture.py:53 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_56` | W8 | i2/link/capture.py:56 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_56_1` | W8 | i2/link/capture.py:56 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_56_2` | W8 | i2/link/capture.py:56 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_assemble_57` | W8 | i2/link/capture.py:57 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_13` | W8 | i2/link/capture.py:13 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_15` | W8 | i2/link/capture.py:15 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_15_1` | W8 | i2/link/capture.py:15 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_15_2` | W8 | i2/link/capture.py:15 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_16` | W8 | i2/link/capture.py:16 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_16_1` | W8 | i2/link/capture.py:16 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_16_2` | W8 | i2/link/capture.py:16 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_17` | W8 | i2/link/capture.py:17 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_19` | W8 | i2/link/capture.py:19 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_19_1` | W8 | i2/link/capture.py:19 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_20` | W8 | i2/link/capture.py:20 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_21` | W8 | i2/link/capture.py:21 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_22` | W8 | i2/link/capture.py:22 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_22_1` | W8 | i2/link/capture.py:22 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_22_2` | W8 | i2/link/capture.py:22 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_23` | W8 | i2/link/capture.py:23 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_23_1` | W8 | i2/link/capture.py:23 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_24` | W8 | i2/link/capture.py:24 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_24_1` | W8 | i2/link/capture.py:24 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_capture_facts_24_2` | W8 | i2/link/capture.py:24 | treatment_validity | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_channels_barrier_16` | W8 | i2/entry/channels.py:16 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_barrier` |
| `w8py_channels_barrier_20` | W8 | i2/entry/channels.py:20 | safety_stop | `i2.tests.entry.test_handoff_vectors.Withheld.test_disconnected_barrier` |
| `w8py_channels_barrier_21` | W8 | i2/entry/channels.py:21 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_barrier` |
| `w8py_channels_barrier_21_1` | W8 | i2/entry/channels.py:21 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_barrier` |
| `w8py_channels_barrier_23` | W8 | i2/entry/channels.py:23 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_barrier` |
| `w8py_channels_close_62` | W8 | i2/entry/channels.py:62 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_init_53` | W8 | i2/entry/channels.py:53 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_init_54` | W8 | i2/entry/channels.py:54 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_init_57` | W8 | i2/entry/channels.py:57 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_pipe_open` |
| `w8py_channels_loss_payload_32` | W8 | i2/entry/channels.py:32 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_loss_payload_32_1` | W8 | i2/entry/channels.py:32 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_loss_payload_32_2` | W8 | i2/entry/channels.py:32 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_loss_payload_33` | W8 | i2/entry/channels.py:33 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_loss_payload_35` | W8 | i2/entry/channels.py:35 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_negative_time` |
| `w8py_channels_loss_payload_36` | W8 | i2/entry/channels.py:36 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_loss_payload_36_1` | W8 | i2/entry/channels.py:36 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_loss_payload_37` | W8 | i2/entry/channels.py:37 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_loss_payload_38` | W8 | i2/entry/channels.py:38 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_loss_payload_39` | W8 | i2/entry/channels.py:39 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_read_68` | W8 | i2/entry/channels.py:68 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_read_71` | W8 | i2/entry/channels.py:71 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_read_72` | W8 | i2/entry/channels.py:72 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_read_73` | W8 | i2/entry/channels.py:73 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_read_76` | W8 | i2/entry/channels.py:76 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_channels_read_78` | W8 | i2/entry/channels.py:78 | safety_stop | `i2.tests.entry.test_handoff_vectors.Withheld.test_flush_order` |
| `w8py_channels_read_79` | W8 | i2/entry/channels.py:79 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_pipe` |
| `w8py_coverage_combine_100` | W8 | i2/entry/coverage.py:100 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_combine_100_1` | W8 | i2/entry/coverage.py:100 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_combine_101` | W8 | i2/entry/coverage.py:101 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_combine_104` | W8 | i2/entry/coverage.py:104 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_combine_104_1` | W8 | i2/entry/coverage.py:104 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_combine_105` | W8 | i2/entry/coverage.py:105 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_combine_106` | W8 | i2/entry/coverage.py:106 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_combine_106_1` | W8 | i2/entry/coverage.py:106 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_combine_109` | W8 | i2/entry/coverage.py:109 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_combine_96` | W8 | i2/entry/coverage.py:96 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_combine_96_1` | W8 | i2/entry/coverage.py:96 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_combine_98` | W8 | i2/entry/coverage.py:98 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_combine_98_1` | W8 | i2/entry/coverage.py:98 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_combine_99` | W8 | i2/entry/coverage.py:99 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_combine_99_1` | W8 | i2/entry/coverage.py:99 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_53_1` | W8 | i2/entry/coverage.py:53 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_54` | W8 | i2/entry/coverage.py:54 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_56` | W8 | i2/entry/coverage.py:56 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_57` | W8 | i2/entry/coverage.py:57 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_57_1` | W8 | i2/entry/coverage.py:57 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_57_2` | W8 | i2/entry/coverage.py:57 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_58` | W8 | i2/entry/coverage.py:58 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_58_1` | W8 | i2/entry/coverage.py:58 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_59` | W8 | i2/entry/coverage.py:59 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_60` | W8 | i2/entry/coverage.py:60 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_60_1` | W8 | i2/entry/coverage.py:60 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_60_2` | W8 | i2/entry/coverage.py:60 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_62` | W8 | i2/entry/coverage.py:62 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_63` | W8 | i2/entry/coverage.py:63 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_64` | W8 | i2/entry/coverage.py:64 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_65` | W8 | i2/entry/coverage.py:65 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_67` | W8 | i2/entry/coverage.py:67 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_68` | W8 | i2/entry/coverage.py:68 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_68_1` | W8 | i2/entry/coverage.py:68 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_69` | W8 | i2/entry/coverage.py:69 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_69_1` | W8 | i2/entry/coverage.py:69 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_72` | W8 | i2/entry/coverage.py:72 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_74` | W8 | i2/entry/coverage.py:74 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_76` | W8 | i2/entry/coverage.py:76 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_77` | W8 | i2/entry/coverage.py:77 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_77_1` | W8 | i2/entry/coverage.py:77 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_77_2` | W8 | i2/entry/coverage.py:77 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_77_3` | W8 | i2/entry/coverage.py:77 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_complete` |
| `w8py_coverage_record_79` | W8 | i2/entry/coverage.py:79 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_record_79_1` | W8 | i2/entry/coverage.py:79 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_record_81` | W8 | i2/entry/coverage.py:81 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_record_81_1` | W8 | i2/entry/coverage.py:81 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_record_81_2` | W8 | i2/entry/coverage.py:81 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_record_83` | W8 | i2/entry/coverage.py:83 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_record_85` | W8 | i2/entry/coverage.py:85 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_schedule_17` | W8 | i2/entry/coverage.py:17 | endpoint_availability | `i2.tests.entry.test_persistence_vectors.Durability.test_schedule` |
| `w8py_coverage_schedule_19` | W8 | i2/entry/coverage.py:19 | endpoint_availability | `i2.tests.entry.test_persistence_vectors.Durability.test_schedule` |
| `w8py_coverage_schedule_19_1` | W8 | i2/entry/coverage.py:19 | endpoint_availability | `i2.tests.entry.test_persistence_vectors.Durability.test_schedule` |
| `w8py_coverage_schedule_19_2` | W8 | i2/entry/coverage.py:19 | endpoint_availability | `i2.tests.entry.test_persistence_vectors.Durability.test_schedule` |
| `w8py_coverage_terminal_29` | W8 | i2/entry/coverage.py:29 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_30` | W8 | i2/entry/coverage.py:30 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_31` | W8 | i2/entry/coverage.py:31 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_32` | W8 | i2/entry/coverage.py:32 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_32_1` | W8 | i2/entry/coverage.py:32 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_36` | W8 | i2/entry/coverage.py:36 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_37` | W8 | i2/entry/coverage.py:37 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_37_1` | W8 | i2/entry/coverage.py:37 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_37_2` | W8 | i2/entry/coverage.py:37 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_38` | W8 | i2/entry/coverage.py:38 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_38_1` | W8 | i2/entry/coverage.py:38 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_38_2` | W8 | i2/entry/coverage.py:38 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_38_3` | W8 | i2/entry/coverage.py:38 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_39` | W8 | i2/entry/coverage.py:39 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_39_1` | W8 | i2/entry/coverage.py:39 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_42` | W8 | i2/entry/coverage.py:42 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_coverage_terminal_43` | W8 | i2/entry/coverage.py:43 | endpoint_availability | `i2.tests.entry.test_protocol_vectors.Protocol.test_terminal` |
| `w8py_cursor_check_heads_206` | W8 | i2/cursor.py:206 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_cursor_check_heads_206_1` | W8 | i2/cursor.py:206 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_cursor_check_heads_206_2` | W8 | i2/cursor.py:206 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_cursor_check_heads_207` | W8 | i2/cursor.py:207 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_cursor_initialize_heads_212` | W8 | i2/cursor.py:212 | engineering_acceptance | `i2.tests.entry.test_persistence_vectors.Durability.test_head` |
| `w8py_cursor_initialize_heads_213` | W8 | i2/cursor.py:213 | engineering_acceptance | `i2.tests.entry.test_persistence_vectors.Durability.test_head` |
| `w8py_cursor_initialize_heads_214` | W8 | i2/cursor.py:214 | engineering_acceptance | `i2.tests.entry.test_persistence_vectors.Durability.test_head` |
| `w8py_cursor_step_301` | W8 | i2/cursor.py:301 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_decision_append_69` | W8 | i2/entry/decision.py:69 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_append_69_1` | W8 | i2/entry/decision.py:69 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_append_72` | W8 | i2/entry/decision.py:72 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_decision_io_error` |
| `w8py_decision_check_26` | W8 | i2/entry/decision.py:26 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_check_26_1` | W8 | i2/entry/decision.py:26 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_check_26_2` | W8 | i2/entry/decision.py:26 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_check_27` | W8 | i2/entry/decision.py:27 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_create_20` | W8 | i2/entry/decision.py:20 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_decision_create` |
| `w8py_decision_create_21` | W8 | i2/entry/decision.py:21 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_decision_create` |
| `w8py_decision_flush_83` | W8 | i2/entry/decision.py:83 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_flush_84` | W8 | i2/entry/decision.py:84 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_34` | W8 | i2/entry/decision.py:34 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_34_1` | W8 | i2/entry/decision.py:34 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_35` | W8 | i2/entry/decision.py:35 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_35_1` | W8 | i2/entry/decision.py:35 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_35_2` | W8 | i2/entry/decision.py:35 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_35_3` | W8 | i2/entry/decision.py:35 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_36` | W8 | i2/entry/decision.py:36 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_36_1` | W8 | i2/entry/decision.py:36 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_37` | W8 | i2/entry/decision.py:37 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_38` | W8 | i2/entry/decision.py:38 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_38_1` | W8 | i2/entry/decision.py:38 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_38_2` | W8 | i2/entry/decision.py:38 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_39_1` | W8 | i2/entry/decision.py:39 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_39_2` | W8 | i2/entry/decision.py:39 | safety_stop | `i2.tests.entry.test_handoff_vectors.Shaped.test_double_inhibition` |
| `w8py_decision_history_40` | W8 | i2/entry/decision.py:40 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_history_41` | W8 | i2/entry/decision.py:41 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_inhibit_89` | W8 | i2/entry/decision.py:89 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_inhibit_89_1` | W8 | i2/entry/decision.py:89 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_inhibit_90` | W8 | i2/entry/decision.py:90 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_inhibit_91` | W8 | i2/entry/decision.py:91 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_interrupt_108` | W8 | i2/entry/decision.py:108 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_interrupted_row` |
| `w8py_decision_interrupt_109` | W8 | i2/entry/decision.py:109 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_interrupted_row` |
| `w8py_decision_interrupt_110` | W8 | i2/entry/decision.py:110 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_interrupted_row` |
| `w8py_decision_put_113` | W8 | i2/entry/decision.py:113 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_interrupted_row` |
| `w8py_decision_put_115` | W8 | i2/entry/decision.py:115 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_interrupted_row` |
| `w8py_decision_put_117` | W8 | i2/entry/decision.py:117 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_interrupted_row` |
| `w8py_decision_put_118` | W8 | i2/entry/decision.py:118 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_interrupted_row` |
| `w8py_decision_put_119` | W8 | i2/entry/decision.py:119 | safety_stop | `i2.tests.entry.test_handoff_vectors.Shaped.test_stop_once` |
| `w8py_decision_put_120` | W8 | i2/entry/decision.py:120 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_interrupted_row` |
| `w8py_decision_setattr_123_1` | W8 | i2/entry/decision.py:123 | safety_stop | `i2.tests.entry.test_history_vectors.Revocation.test_recorder_trip` |
| `w8py_decision_setattr_123_2` | W8 | i2/entry/decision.py:123 | safety_stop | `i2.tests.entry.test_history_vectors.Revocation.test_recorder_trip` |
| `w8py_decision_setattr_126` | W8 | i2/entry/decision.py:126 | safety_stop | `i2.tests.entry.test_history_vectors.Revocation.test_recorder_trip` |
| `w8py_decision_turn_51` | W8 | i2/entry/decision.py:51 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_turn_53` | W8 | i2/entry/decision.py:53 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_contention` |
| `w8py_decision_turn_55` | W8 | i2/entry/decision.py:55 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_turn_58` | W8 | i2/entry/decision.py:58 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_contention` |
| `w8py_decision_turn_60` | W8 | i2/entry/decision.py:60 | safety_stop | `i2.tests.entry.test_handoff_vectors.Shaped.test_wait_deadline` |
| `w8py_decision_turn_63` | W8 | i2/entry/decision.py:63 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_decision_turn_76` | W8 | i2/entry/decision.py:76 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_decisions` |
| `w8py_dependencies_document_150` | W8 | i2/entry/dependencies.py:150 | endpoint_availability | `i2.tests.entry.test_handoff_vectors.Boundaries.test_contrasts` |
| `w8py_dependencies_document_154` | W8 | i2/entry/dependencies.py:154 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_tail` |
| `w8py_dependencies_document_156` | W8 | i2/entry/dependencies.py:156 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_tail` |
| `w8py_dependencies_evaluate_20` | W8 | i2/entry/dependencies.py:20 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_graph` |
| `w8py_dependencies_evaluate_24` | W8 | i2/entry/dependencies.py:24 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_graph` |
| `w8py_dependencies_evaluate_24_1` | W8 | i2/entry/dependencies.py:24 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_graph` |
| `w8py_dependencies_evaluate_26` | W8 | i2/entry/dependencies.py:26 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_graph` |
| `w8py_dependencies_evaluate_26_1` | W8 | i2/entry/dependencies.py:26 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_graph` |
| `w8py_dependencies_evaluate_26_2` | W8 | i2/entry/dependencies.py:26 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_graph` |
| `w8py_dependencies_evaluate_28` | W8 | i2/entry/dependencies.py:28 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_graph` |
| `w8py_dependencies_evaluate_29` | W8 | i2/entry/dependencies.py:29 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_graph` |
| `w8py_dependencies_final_109` | W8 | i2/entry/dependencies.py:109 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_109_1` | W8 | i2/entry/dependencies.py:109 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_110` | W8 | i2/entry/dependencies.py:110 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_110_1` | W8 | i2/entry/dependencies.py:110 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_110_2` | W8 | i2/entry/dependencies.py:110 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_111` | W8 | i2/entry/dependencies.py:111 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_111_1` | W8 | i2/entry/dependencies.py:111 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_120_1` | W8 | i2/entry/dependencies.py:120 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_122` | W8 | i2/entry/dependencies.py:122 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_122_1` | W8 | i2/entry/dependencies.py:122 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_122_2` | W8 | i2/entry/dependencies.py:122 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_123` | W8 | i2/entry/dependencies.py:123 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_123_1` | W8 | i2/entry/dependencies.py:123 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_124` | W8 | i2/entry/dependencies.py:124 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_125` | W8 | i2/entry/dependencies.py:125 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_125_1` | W8 | i2/entry/dependencies.py:125 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_126` | W8 | i2/entry/dependencies.py:126 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_130` | W8 | i2/entry/dependencies.py:130 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_130_1` | W8 | i2/entry/dependencies.py:130 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_131` | W8 | i2/entry/dependencies.py:131 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_131_1` | W8 | i2/entry/dependencies.py:131 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_133` | W8 | i2/entry/dependencies.py:133 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_133_1` | W8 | i2/entry/dependencies.py:133 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_135` | W8 | i2/entry/dependencies.py:135 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_136` | W8 | i2/entry/dependencies.py:136 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_136_1` | W8 | i2/entry/dependencies.py:136 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_137_1` | W8 | i2/entry/dependencies.py:137 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_139` | W8 | i2/entry/dependencies.py:139 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_141_1` | W8 | i2/entry/dependencies.py:141 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_144` | W8 | i2/entry/dependencies.py:144 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_144_1` | W8 | i2/entry/dependencies.py:144 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_145` | W8 | i2/entry/dependencies.py:145 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_final_146` | W8 | i2/entry/dependencies.py:146 | endpoint_availability | `i2.tests.entry.test_joined_review.Joined.test_cut_requires_fences` |
| `w8py_dependencies_register_40` | W8 | i2/entry/dependencies.py:40 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_shared` |
| `w8py_dependencies_register_46` | W8 | i2/entry/dependencies.py:46 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_48` | W8 | i2/entry/dependencies.py:48 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_50` | W8 | i2/entry/dependencies.py:50 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_52` | W8 | i2/entry/dependencies.py:52 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_54` | W8 | i2/entry/dependencies.py:54 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_57` | W8 | i2/entry/dependencies.py:57 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_shared` |
| `w8py_dependencies_register_61` | W8 | i2/entry/dependencies.py:61 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_62` | W8 | i2/entry/dependencies.py:62 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_65` | W8 | i2/entry/dependencies.py:65 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_66` | W8 | i2/entry/dependencies.py:66 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_66_1` | W8 | i2/entry/dependencies.py:66 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_69` | W8 | i2/entry/dependencies.py:69 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_70` | W8 | i2/entry/dependencies.py:70 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_75` | W8 | i2/entry/dependencies.py:75 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_78` | W8 | i2/entry/dependencies.py:78 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_79` | W8 | i2/entry/dependencies.py:79 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_81` | W8 | i2/entry/dependencies.py:81 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_82` | W8 | i2/entry/dependencies.py:82 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_84` | W8 | i2/entry/dependencies.py:84 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_85` | W8 | i2/entry/dependencies.py:85 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_86` | W8 | i2/entry/dependencies.py:86 | endpoint_availability | `i2.tests.entry.test_handoff_vectors.Boundaries.test_contrasts` |
| `w8py_dependencies_register_86_1` | W8 | i2/entry/dependencies.py:86 | endpoint_availability | `i2.tests.entry.test_handoff_vectors.Boundaries.test_contrasts` |
| `w8py_dependencies_register_86_2` | W8 | i2/entry/dependencies.py:86 | endpoint_availability | `i2.tests.entry.test_handoff_vectors.Boundaries.test_contrasts` |
| `w8py_dependencies_register_91` | W8 | i2/entry/dependencies.py:91 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_92` | W8 | i2/entry/dependencies.py:92 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_93` | W8 | i2/entry/dependencies.py:93 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_94` | W8 | i2/entry/dependencies.py:94 | endpoint_availability | `i2.tests.entry.test_handoff_vectors.Boundaries.test_contrasts` |
| `w8py_dependencies_register_95` | W8 | i2/entry/dependencies.py:95 | endpoint_availability | `i2.tests.entry.test_handoff_vectors.Boundaries.test_contrasts` |
| `w8py_dependencies_register_96` | W8 | i2/entry/dependencies.py:96 | endpoint_availability | `i2.tests.entry.test_handoff_vectors.Boundaries.test_contrasts` |
| `w8py_dependencies_register_96_1` | W8 | i2/entry/dependencies.py:96 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_98` | W8 | i2/entry/dependencies.py:98 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_dependencies_register_99` | W8 | i2/entry/dependencies.py:99 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_pairs` |
| `w8py_deployment_bind_112` | W8 | i2/entry/deployment.py:112 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_114` | W8 | i2/entry/deployment.py:114 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_115` | W8 | i2/entry/deployment.py:115 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_116` | W8 | i2/entry/deployment.py:116 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_bind_118` | W8 | i2/entry/deployment.py:118 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_119` | W8 | i2/entry/deployment.py:119 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_120` | W8 | i2/entry/deployment.py:120 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_121` | W8 | i2/entry/deployment.py:121 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_122` | W8 | i2/entry/deployment.py:122 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_123` | W8 | i2/entry/deployment.py:123 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_125` | W8 | i2/entry/deployment.py:125 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_bind_125_1` | W8 | i2/entry/deployment.py:125 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_bind_127` | W8 | i2/entry/deployment.py:127 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_bind_130` | W8 | i2/entry/deployment.py:130 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_review_route` |
| `w8py_deployment_bind_131` | W8 | i2/entry/deployment.py:131 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_131_1` | W8 | i2/entry/deployment.py:131 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_132` | W8 | i2/entry/deployment.py:132 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_review_route` |
| `w8py_deployment_bind_132_1` | W8 | i2/entry/deployment.py:132 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_review_route` |
| `w8py_deployment_bind_135` | W8 | i2/entry/deployment.py:135 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_bind_136` | W8 | i2/entry/deployment.py:136 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_bind_137` | W8 | i2/entry/deployment.py:137 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Boundaries.test_lifecycle_order` |
| `w8py_deployment_bind_139` | W8 | i2/entry/deployment.py:139 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_139_2` | W8 | i2/entry/deployment.py:139 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_141` | W8 | i2/entry/deployment.py:140 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_142` | W8 | i2/entry/deployment.py:141 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_bind_142_1` | W8 | i2/entry/deployment.py:141 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_bind_143` | W8 | i2/entry/deployment.py:142 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_bind_144` | W8 | i2/entry/deployment.py:143 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_bind_147` | W8 | i2/entry/deployment.py:146 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_bind_148` | W8 | i2/entry/deployment.py:147 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_148_1` | W8 | i2/entry/deployment.py:147 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_148_2` | W8 | i2/entry/deployment.py:147 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_150` | W8 | i2/entry/deployment.py:149 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_150_1` | W8 | i2/entry/deployment.py:149 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_151` | W8 | i2/entry/deployment.py:150 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_152` | W8 | i2/entry/deployment.py:151 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_154` | W8 | i2/entry/deployment.py:153 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_155` | W8 | i2/entry/deployment.py:154 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_156` | W8 | i2/entry/deployment.py:155 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_170` | W8 | i2/entry/deployment.py:169 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_review_route` |
| `w8py_deployment_bind_170_1` | W8 | i2/entry/deployment.py:169 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_review_route` |
| `w8py_deployment_bind_170_2` | W8 | i2/entry/deployment.py:169 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_review_route` |
| `w8py_deployment_bind_172` | W8 | i2/entry/deployment.py:171 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_174` | W8 | i2/entry/deployment.py:173 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_174_1` | W8 | i2/entry/deployment.py:173 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_178` | W8 | i2/entry/deployment.py:177 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_bind_180` | W8 | i2/entry/deployment.py:179 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_capture_79` | W8 | i2/entry/deployment.py:79 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_start` |
| `w8py_deployment_capture_81` | W8 | i2/entry/deployment.py:81 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_start` |
| `w8py_deployment_capture_81_1` | W8 | i2/entry/deployment.py:81 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_start` |
| `w8py_deployment_capture_82` | W8 | i2/entry/deployment.py:82 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_start` |
| `w8py_deployment_capture_83` | W8 | i2/entry/deployment.py:83 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_start` |
| `w8py_deployment_capture_83_1` | W8 | i2/entry/deployment.py:83 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_start` |
| `w8py_deployment_capture_84` | W8 | i2/entry/deployment.py:84 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_start` |
| `w8py_deployment_capture_85` | W8 | i2/entry/deployment.py:85 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_start` |
| `w8py_deployment_capture_86` | W8 | i2/entry/deployment.py:86 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_start` |
| `w8py_deployment_capture_86_1` | W8 | i2/entry/deployment.py:86 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_start` |
| `w8py_deployment_capture_87` | W8 | i2/entry/deployment.py:87 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_start` |
| `w8py_deployment_capture_87_1` | W8 | i2/entry/deployment.py:87 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_start` |
| `w8py_deployment_checked_handoff_32_1` | W8 | i2/entry/deployment.py:32 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_recheck_handoff` |
| `w8py_deployment_checked_handoff_38` | W8 | i2/entry/deployment.py:38 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_recheck_handoff` |
| `w8py_deployment_checked_handoff_39` | W8 | i2/entry/deployment.py:39 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_recheck_handoff` |
| `w8py_deployment_checked_handoff_40` | W8 | i2/entry/deployment.py:40 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_recheck_handoff` |
| `w8py_deployment_checked_handoff_41` | W8 | i2/entry/deployment.py:41 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_recheck_handoff` |
| `w8py_deployment_checked_handoff_42` | W8 | i2/entry/deployment.py:42 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_recheck_handoff` |
| `w8py_deployment_checked_handoff_43` | W8 | i2/entry/deployment.py:43 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_recheck_handoff` |
| `w8py_deployment_command_159` | W8 | i2/entry/deployment.py:158 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_command_160` | W8 | i2/entry/deployment.py:159 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_command_160_1` | W8 | i2/entry/deployment.py:159 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_executable_19` | W8 | i2/entry/deployment.py:19 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_executable_19_1` | W8 | i2/entry/deployment.py:19 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_executable_20` | W8 | i2/entry/deployment.py:20 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_executable_20_1` | W8 | i2/entry/deployment.py:20 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_executable_21` | W8 | i2/entry/deployment.py:21 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_deployment_permission_100` | W8 | i2/entry/deployment.py:100 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_deployment_permission_100_1` | W8 | i2/entry/deployment.py:100 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_deployment_permission_100_2` | W8 | i2/entry/deployment.py:100 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_deployment_permission_101` | W8 | i2/entry/deployment.py:101 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_deployment_permission_101_1` | W8 | i2/entry/deployment.py:101 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_deployment_permission_94` | W8 | i2/entry/deployment.py:94 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_deployment_permission_94_1` | W8 | i2/entry/deployment.py:94 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_deployment_permission_96` | W8 | i2/entry/deployment.py:96 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_deployment_permission_96_1` | W8 | i2/entry/deployment.py:96 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_deployment_permission_99` | W8 | i2/entry/deployment.py:99 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_deployment_permission_99_1` | W8 | i2/entry/deployment.py:99 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_deployment_permission_99_2` | W8 | i2/entry/deployment.py:99 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_deployment_prepare_163` | W8 | i2/entry/deployment.py:162 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_prepare_163_1` | W8 | i2/entry/deployment.py:162 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_prepare_164` | W8 | i2/entry/deployment.py:163 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_replay_167` | W8 | i2/entry/deployment.py:166 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_review_route` |
| `w8py_deployment_replay_167_1` | W8 | i2/entry/deployment.py:166 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_review_route` |
| `w8py_deployment_replay_168` | W8 | i2/entry/deployment.py:167 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_replay_comparison_176` | W8 | i2/entry/deployment.py:175 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_deployment_udp_stage_48` | W8 | i2/entry/deployment.py:48 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_48_1` | W8 | i2/entry/deployment.py:48 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_48_2` | W8 | i2/entry/deployment.py:48 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_49` | W8 | i2/entry/deployment.py:49 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_49_1` | W8 | i2/entry/deployment.py:49 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_51` | W8 | i2/entry/deployment.py:51 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_55` | W8 | i2/entry/deployment.py:55 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_59` | W8 | i2/entry/deployment.py:59 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_59_1` | W8 | i2/entry/deployment.py:59 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_60` | W8 | i2/entry/deployment.py:60 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_61` | W8 | i2/entry/deployment.py:61 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_62` | W8 | i2/entry/deployment.py:62 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_65` | W8 | i2/entry/deployment.py:65 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_66` | W8 | i2/entry/deployment.py:66 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_67` | W8 | i2/entry/deployment.py:67 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_deployment_udp_stage_68` | W8 | i2/entry/deployment.py:68 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_freeze_candidate_176` | W8 | i2/entry/freeze.py:176 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Withheld.test_frozen_paths` |
| `w8py_freeze_revalidate_156` | W8 | i2/entry/freeze.py:156 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_inventory` |
| `w8py_freeze_revalidate_156_1` | W8 | i2/entry/freeze.py:156 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_inventory` |
| `w8py_freeze_revalidate_158` | W8 | i2/entry/freeze.py:158 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_inventory` |
| `w8py_freeze_revalidate_160` | W8 | i2/entry/freeze.py:160 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_inventory` |
| `w8py_freeze_revalidate_160_1` | W8 | i2/entry/freeze.py:160 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_inventory` |
| `w8py_freeze_revalidate_160_2` | W8 | i2/entry/freeze.py:160 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_inventory` |
| `w8py_freeze_revalidate_164` | W8 | i2/entry/freeze.py:164 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_inventory` |
| `w8py_freeze_revalidate_164_1` | W8 | i2/entry/freeze.py:164 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_inventory` |
| `w8py_freeze_revalidate_166` | W8 | i2/entry/freeze.py:166 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_inventory` |
| `w8py_freeze_revalidate_168` | W8 | i2/entry/freeze.py:168 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_inventory` |
| `w8py_freeze_revalidate_171` | W8 | i2/entry/freeze.py:171 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Boundaries.test_invalid_history` |
| `w8py_freeze_same_execution_181` | W8 | i2/entry/freeze.py:181 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Withheld.test_frozen_paths` |
| `w8py_freeze_same_execution_182` | W8 | i2/entry/freeze.py:182 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_inventory` |
| `w8py_freeze_same_execution_183` | W8 | i2/entry/freeze.py:183 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_inventory` |
| `w8py_history_comparison_100` | W8 | i2/entry/history.py:103 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Boundaries.test_comparison` |
| `w8py_history_comparison_103` | W8 | i2/entry/history.py:106 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_history_comparison_103_1` | W8 | i2/entry/history.py:106 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_history_comparison_103_2` | W8 | i2/entry/history.py:106 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_history_comparison_103_3` | W8 | i2/entry/history.py:106 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_history_comparison_104` | W8 | i2/entry/history.py:107 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_history_comparison_105` | W8 | i2/entry/history.py:108 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_comparison_receipts` |
| `w8py_history_comparison_106` | W8 | i2/entry/history.py:109 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_comparison_receipts` |
| `w8py_history_comparison_107` | W8 | i2/entry/history.py:110 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_history_comparison_110` | W8 | i2/entry/history.py:113 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Boundaries.test_comparison` |
| `w8py_history_comparison_110_1` | W8 | i2/entry/history.py:113 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Boundaries.test_comparison` |
| `w8py_history_comparison_113` | W8 | i2/entry/history.py:116 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_history_comparison_113_1` | W8 | i2/entry/history.py:116 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_history_comparison_114` | W8 | i2/entry/history.py:117 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Boundaries.test_comparison` |
| `w8py_history_comparison_114_1` | W8 | i2/entry/history.py:117 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Boundaries.test_comparison` |
| `w8py_history_comparison_98` | W8 | i2/entry/history.py:101 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_comparison_receipts` |
| `w8py_history_ladder_39` | W8 | i2/entry/history.py:39 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_39_1` | W8 | i2/entry/history.py:39 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_40` | W8 | i2/entry/history.py:40 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_41` | W8 | i2/entry/history.py:41 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_41_1` | W8 | i2/entry/history.py:41 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_44` | W8 | i2/entry/history.py:44 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_46` | W8 | i2/entry/history.py:46 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_47` | W8 | i2/entry/history.py:47 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_47_1` | W8 | i2/entry/history.py:47 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_49` | W8 | i2/entry/history.py:49 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_49_1` | W8 | i2/entry/history.py:49 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_52` | W8 | i2/entry/history.py:52 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_52_1` | W8 | i2/entry/history.py:52 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_54` | W8 | i2/entry/history.py:54 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_58` | W8 | i2/entry/history.py:58 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_58_1` | W8 | i2/entry/history.py:58 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_58_2` | W8 | i2/entry/history.py:58 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Withheld.test_adoption_receipt` |
| `w8py_history_ladder_61` | W8 | i2/entry/history.py:61 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_62` | W8 | i2/entry/history.py:62 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_62_1` | W8 | i2/entry/history.py:62 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_65` | W8 | i2/entry/history.py:65 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_67` | W8 | i2/entry/history.py:67 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_70` | W8 | i2/entry/history.py:70 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_70_1` | W8 | i2/entry/history.py:70 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_71` | W8 | i2/entry/history.py:71 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_71_1` | W8 | i2/entry/history.py:71 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_78` | W8 | i2/entry/history.py:78 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_78_1` | W8 | i2/entry/history.py:78 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_80` | W8 | i2/entry/history.py:80 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_history_ladder_80_1` | W8 | i2/entry/history.py:80 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_history_ladder_80_2` | W8 | i2/entry/history.py:80 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_history_ladder_80_3` | W8 | i2/entry/history.py:80 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_history_ladder_81` | W8 | i2/entry/history.py:81 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_history_ladder_81_1` | W8 | i2/entry/history.py:81 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_history_ladder_82` | W8 | i2/entry/history.py:82 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_history_ladder_84` | W8 | i2/entry/history.py:84 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_85` | W8 | i2/entry/history.py:85 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_85_1` | W8 | i2/entry/history.py:85 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Withheld.test_adoption_receipt` |
| `w8py_history_ladder_86` | W8 | i2/entry/history.py:86 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_88` | W8 | i2/entry/history.py:88 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_90` | W8 | i2/entry/history.py:90 | engineering_acceptance | `i2.tests.entry.test_history_vectors.Receipt.test_receipts` |
| `w8py_history_ladder_92` | W8 | i2/entry/history.py:94 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_history_ladder_93` | W8 | i2/entry/history.py:96 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_history_receipts_16` | W8 | i2/entry/history.py:16 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_bootstrap` |
| `w8py_history_receipts_17` | W8 | i2/entry/history.py:17 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_history_receipts_17_1` | W8 | i2/entry/history.py:17 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_history_receipts_17_2` | W8 | i2/entry/history.py:17 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_history_receipts_24` | W8 | i2/entry/history.py:24 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_bootstrap` |
| `w8py_history_receipts_24_1` | W8 | i2/entry/history.py:24 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_bootstrap` |
| `w8py_history_receipts_24_2` | W8 | i2/entry/history.py:24 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_bootstrap` |
| `w8py_history_receipts_25` | W8 | i2/entry/history.py:25 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_bootstrap` |
| `w8py_history_receipts_26` | W8 | i2/entry/history.py:26 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_bootstrap` |
| `w8py_i2_run_gates_41` | W8 | i2_run.py:41 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_i2_run_gates_42` | W8 | i2_run.py:42 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Withheld.test_cli_check` |
| `w8py_i2_run_main_57` | W8 | i2_run.py:57 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_injected_dispatch` |
| `w8py_i2_run_main_59` | W8 | i2_run.py:59 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_injected_dispatch` |
| `w8py_i2_run_main_62` | W8 | i2_run.py:62 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_injected_dispatch` |
| `w8py_i2_run_main_63` | W8 | i2_run.py:63 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Withheld.test_cli_check` |
| `w8py_i2_run_main_74_1` | W8 | i2_run.py:74 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Withheld.test_cli_check` |
| `w8py_i2_run_main_76` | W8 | i2_run.py:76 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Boundaries.test_dispatch_status` |
| `w8py_i2_run_main_76_1` | W8 | i2_run.py:76 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Boundaries.test_dispatch_status` |
| `w8py_integrate_decisions_816` | W8 | i2/capture/integrate.py:878 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_auxiliary` |
| `w8py_integrate_decisions_816_1` | W8 | i2/capture/integrate.py:878 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_auxiliary` |
| `w8py_ledger_add_41` | W8 | i2/entry/ledger.py:41 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_history_batch` |
| `w8py_ledger_add_42` | W8 | i2/entry/ledger.py:42 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_history_batch` |
| `w8py_ledger_add_44` | W8 | i2/entry/ledger.py:44 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_history_batch` |
| `w8py_ledger_append_67` | W8 | i2/entry/ledger.py:67 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_append_68` | W8 | i2/entry/ledger.py:68 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_append_72` | W8 | i2/entry/ledger.py:72 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_history_batch` |
| `w8py_ledger_call_167` | W8 | i2/entry/ledger.py:167 | safety_stop | `i2.tests.entry.test_history_vectors.Receipt.test_ledger_rpc` |
| `w8py_ledger_extension_51` | W8 | i2/entry/ledger.py:51 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_charge_batch` |
| `w8py_ledger_extension_57` | W8 | i2/entry/ledger.py:57 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_history_batch` |
| `w8py_ledger_extension_58` | W8 | i2/entry/ledger.py:58 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_history_batch` |
| `w8py_ledger_init_187` | W8 | i2/entry/ledger.py:187 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_advance` |
| `w8py_ledger_init_187_1` | W8 | i2/entry/ledger.py:187 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_advance` |
| `w8py_ledger_init_187_2` | W8 | i2/entry/ledger.py:187 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_advance` |
| `w8py_ledger_init_31` | W8 | i2/entry/ledger.py:31 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_history_batch` |
| `w8py_ledger_init_37` | W8 | i2/entry/ledger.py:37 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_history_batch` |
| `w8py_ledger_init_38` | W8 | i2/entry/ledger.py:38 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_history_batch` |
| `w8py_ledger_native_inventory_258` | W8 | i2/entry/ledger.py:258 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_259` | W8 | i2/entry/ledger.py:259 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_259_1` | W8 | i2/entry/ledger.py:259 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_260` | W8 | i2/entry/ledger.py:260 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_262` | W8 | i2/entry/ledger.py:262 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_263` | W8 | i2/entry/ledger.py:263 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_263_1` | W8 | i2/entry/ledger.py:263 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_264` | W8 | i2/entry/ledger.py:264 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_264_1` | W8 | i2/entry/ledger.py:264 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_266` | W8 | i2/entry/ledger.py:266 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_266_1` | W8 | i2/entry/ledger.py:266 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_268` | W8 | i2/entry/ledger.py:268 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_269` | W8 | i2/entry/ledger.py:269 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_269_1` | W8 | i2/entry/ledger.py:269 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_270` | W8 | i2/entry/ledger.py:270 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_271` | W8 | i2/entry/ledger.py:271 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_271_1` | W8 | i2/entry/ledger.py:271 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_271_2` | W8 | i2/entry/ledger.py:271 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_273` | W8 | i2/entry/ledger.py:273 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_276` | W8 | i2/entry/ledger.py:276 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_276_1` | W8 | i2/entry/ledger.py:276 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_native_inventory_276_2` | W8 | i2/entry/ledger.py:276 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_100` | W8 | i2/entry/ledger.py:100 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_101` | W8 | i2/entry/ledger.py:101 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_103` | W8 | i2/entry/ledger.py:103 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_104` | W8 | i2/entry/ledger.py:104 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_105` | W8 | i2/entry/ledger.py:105 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_107` | W8 | i2/entry/ledger.py:107 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_107_1` | W8 | i2/entry/ledger.py:107 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_108` | W8 | i2/entry/ledger.py:108 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_109` | W8 | i2/entry/ledger.py:109 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_110` | W8 | i2/entry/ledger.py:110 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_111` | W8 | i2/entry/ledger.py:111 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_112` | W8 | i2/entry/ledger.py:112 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_113` | W8 | i2/entry/ledger.py:113 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_115` | W8 | i2/entry/ledger.py:115 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_invalid_history` |
| `w8py_ledger_recover_118` | W8 | i2/entry/ledger.py:118 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_120` | W8 | i2/entry/ledger.py:120 | safety_stop | `i2.tests.entry.test_history_vectors.Revocation.test_recovery_head` |
| `w8py_ledger_recover_123` | W8 | i2/entry/ledger.py:123 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_125` | W8 | i2/entry/ledger.py:125 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_127` | W8 | i2/entry/ledger.py:127 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_128` | W8 | i2/entry/ledger.py:128 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_129` | W8 | i2/entry/ledger.py:129 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_130` | W8 | i2/entry/ledger.py:130 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_131` | W8 | i2/entry/ledger.py:131 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_134` | W8 | i2/entry/ledger.py:134 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_cancel` |
| `w8py_ledger_recover_135` | W8 | i2/entry/ledger.py:135 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_cancel` |
| `w8py_ledger_recover_138` | W8 | i2/entry/ledger.py:138 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_139` | W8 | i2/entry/ledger.py:139 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_142` | W8 | i2/entry/ledger.py:142 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_142_1` | W8 | i2/entry/ledger.py:142 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_143` | W8 | i2/entry/ledger.py:143 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_144` | W8 | i2/entry/ledger.py:144 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_146` | W8 | i2/entry/ledger.py:146 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_146_1` | W8 | i2/entry/ledger.py:146 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_146_2` | W8 | i2/entry/ledger.py:146 | safety_stop | `i2.tests.entry.test_history_vectors.Revocation.test_recovery_head` |
| `w8py_ledger_recover_146_3` | W8 | i2/entry/ledger.py:146 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_147` | W8 | i2/entry/ledger.py:147 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_148` | W8 | i2/entry/ledger.py:148 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_release_recovery` |
| `w8py_ledger_recover_148_1` | W8 | i2/entry/ledger.py:148 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_release_recovery` |
| `w8py_ledger_recover_150` | W8 | i2/entry/ledger.py:150 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_150_1` | W8 | i2/entry/ledger.py:150 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_151` | W8 | i2/entry/ledger.py:151 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_153` | W8 | i2/entry/ledger.py:153 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_154` | W8 | i2/entry/ledger.py:154 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_78` | W8 | i2/entry/ledger.py:78 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_83` | W8 | i2/entry/ledger.py:83 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_86` | W8 | i2/entry/ledger.py:86 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_88` | W8 | i2/entry/ledger.py:88 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_89` | W8 | i2/entry/ledger.py:89 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_93` | W8 | i2/entry/ledger.py:93 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_94` | W8 | i2/entry/ledger.py:94 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_94_1` | W8 | i2/entry/ledger.py:94 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_95` | W8 | i2/entry/ledger.py:95 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_95_1` | W8 | i2/entry/ledger.py:95 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_96` | W8 | i2/entry/ledger.py:96 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_recover_97` | W8 | i2/entry/ledger.py:97 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_request_197` | W8 | i2/entry/ledger.py:197 | safety_stop | `i2.tests.entry.test_history_vectors.Revocation.test_recovery_head` |
| `w8py_ledger_request_198` | W8 | i2/entry/ledger.py:198 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_partial_charge` |
| `w8py_ledger_request_199` | W8 | i2/entry/ledger.py:199 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_request_200` | W8 | i2/entry/ledger.py:200 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_request_202` | W8 | i2/entry/ledger.py:202 | safety_stop | `i2.tests.entry.test_handoff_vectors.Withheld.test_extension_result` |
| `w8py_ledger_request_204` | W8 | i2/entry/ledger.py:204 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_request_207` | W8 | i2/entry/ledger.py:207 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_request_208` | W8 | i2/entry/ledger.py:208 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_request_208_1` | W8 | i2/entry/ledger.py:208 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_request_212` | W8 | i2/entry/ledger.py:212 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_request_212_1` | W8 | i2/entry/ledger.py:212 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_request_212_2` | W8 | i2/entry/ledger.py:212 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_request_212_3` | W8 | i2/entry/ledger.py:212 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_request_213` | W8 | i2/entry/ledger.py:213 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_request_214` | W8 | i2/entry/ledger.py:214 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_request_batch` |
| `w8py_ledger_request_215` | W8 | i2/entry/ledger.py:215 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_partial_charge` |
| `w8py_ledger_request_216` | W8 | i2/entry/ledger.py:216 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_request_216_1` | W8 | i2/entry/ledger.py:216 | safety_stop | `i2.tests.entry.test_handoff_vectors.Withheld.test_extension_result` |
| `w8py_ledger_request_217` | W8 | i2/entry/ledger.py:217 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_advance` |
| `w8py_ledger_request_217_1` | W8 | i2/entry/ledger.py:217 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_advance` |
| `w8py_ledger_request_218` | W8 | i2/entry/ledger.py:218 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_serve_230` | W8 | i2/entry/ledger.py:230 | safety_stop | `i2.tests.entry.test_history_vectors.Receipt.test_ledger_rpc` |
| `w8py_ledger_serve_233` | W8 | i2/entry/ledger.py:233 | safety_stop | `i2.tests.entry.test_history_vectors.Receipt.test_ledger_rpc` |
| `w8py_ledger_serve_240` | W8 | i2/entry/ledger.py:240 | safety_stop | `i2.tests.entry.test_history_vectors.Receipt.test_ledger_rpc` |
| `w8py_ledger_serve_242` | W8 | i2/entry/ledger.py:242 | safety_stop | `i2.tests.entry.test_history_vectors.Receipt.test_ledger_rpc` |
| `w8py_ledger_settle_290` | W8 | i2/entry/ledger.py:290 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_cancel` |
| `w8py_ledger_settle_290_1` | W8 | i2/entry/ledger.py:290 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_cancel` |
| `w8py_ledger_settle_290_2` | W8 | i2/entry/ledger.py:290 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_cancel` |
| `w8py_ledger_settle_293` | W8 | i2/entry/ledger.py:293 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_cancel` |
| `w8py_ledger_settle_297` | W8 | i2/entry/ledger.py:297 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_settle_297_1` | W8 | i2/entry/ledger.py:297 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_settle_299` | W8 | i2/entry/ledger.py:299 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_settle_304_1` | W8 | i2/entry/ledger.py:304 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_settle_308` | W8 | i2/entry/ledger.py:308 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_settle_308_1` | W8 | i2/entry/ledger.py:308 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_settle_308_2` | W8 | i2/entry/ledger.py:308 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_settle_308_3` | W8 | i2/entry/ledger.py:308 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_settle_309` | W8 | i2/entry/ledger.py:309 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_settle_310` | W8 | i2/entry/ledger.py:310 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_validate_249` | W8 | i2/entry/ledger.py:249 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_validate_249_1` | W8 | i2/entry/ledger.py:249 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_validate_249_2` | W8 | i2/entry/ledger.py:249 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_validate_250` | W8 | i2/entry/ledger.py:250 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_validate_250_1` | W8 | i2/entry/ledger.py:250 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_validate_251` | W8 | i2/entry/ledger.py:251 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_validate_252` | W8 | i2/entry/ledger.py:252 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_ledger_validate_252_1` | W8 | i2/entry/ledger.py:252 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_settled` |
| `w8py_live_attempt_378` | W8 | i2/entry/live.py:379 | safety_stop | `i2.tests.entry.test_handoff_vectors.Withheld.test_unshaped_pipe` |
| `w8py_live_attempt_378_1` | W8 | i2/entry/live.py:379 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_proxy_pipe` |
| `w8py_live_attempt_378_2` | W8 | i2/entry/live.py:379 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_proxy_pipe` |
| `w8py_live_attempt_378_3` | W8 | i2/entry/live.py:379 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_proxy_pipe` |
| `w8py_live_attempt_398` | W8 | i2/entry/live.py:399 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_proxy_pipe` |
| `w8py_live_attempt_398_2` | W8 | i2/entry/live.py:399 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_proxy_pipe` |
| `w8py_live_attempt_406` | W8 | i2/entry/live.py:407 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_recomputed_failure` |
| `w8py_live_attempt_409` | W8 | i2/entry/live.py:410 | treatment_validity | `i2.tests.entry.test_launcher_vectors.Launch.test_settlement` |
| `w8py_live_attempt_414` | W8 | i2/entry/live.py:415 | treatment_validity | `i2.tests.entry.test_launcher_vectors.Launch.test_settlement` |
| `w8py_live_attempt_414_1` | W8 | i2/entry/live.py:415 | treatment_validity | `i2.tests.entry.test_launcher_vectors.Launch.test_settlement` |
| `w8py_live_attempt_416` | W8 | i2/entry/live.py:417 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_settlement` |
| `w8py_live_attempt_422` | W8 | i2/entry/live.py:423 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_settlement` |
| `w8py_live_attempt_425` | W8 | i2/entry/live.py:426 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_settlement` |
| `w8py_progression_media_us_74` | W8 | i2/entry/progression.py:74 | treatment_validity | `i2.tests.entry.test_boundaries.Evidence.test_elapsed` |
| `w8py_progression_media_us_74_1` | W8 | i2/entry/progression.py:74 | treatment_validity | `i2.tests.entry.test_boundaries.Evidence.test_elapsed` |
| `w8py_progression_media_us_74_2` | W8 | i2/entry/progression.py:74 | treatment_validity | `i2.tests.entry.test_boundaries.Evidence.test_elapsed` |
| `w8py_progression_media_us_76` | W8 | i2/entry/progression.py:76 | treatment_validity | `i2.tests.entry.test_boundaries.Evidence.test_elapsed` |
| `w8py_readiness_append_491` | W8 | i2/entry/readiness.py:494 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_append_493` | W8 | i2/entry/readiness.py:496 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_apply_123` | W8 | i2/entry/readiness.py:115 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_apply_124` | W8 | i2/entry/readiness.py:116 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_apply_125` | W8 | i2/entry/readiness.py:117 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_apply_125_1` | W8 | i2/entry/readiness.py:117 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_apply_127` | W8 | i2/entry/readiness.py:119 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Boundaries.test_unequal_inputs` |
| `w8py_readiness_apply_128` | W8 | i2/entry/readiness.py:120 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_apply_169` | W8 | i2/entry/readiness.py:162 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_storage_decision` |
| `w8py_readiness_apply_169_1` | W8 | i2/entry/readiness.py:162 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_storage_decision` |
| `w8py_readiness_apply_169_2` | W8 | i2/entry/readiness.py:162 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_storage_decision` |
| `w8py_readiness_apply_170` | W8 | i2/entry/readiness.py:163 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_storage_decision` |
| `w8py_readiness_apply_170_1` | W8 | i2/entry/readiness.py:163 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_storage_decision` |
| `w8py_readiness_apply_171` | W8 | i2/entry/readiness.py:164 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_storage_decision` |
| `w8py_readiness_assess_605` | W8 | i2/entry/readiness.py:615 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_assessment` |
| `w8py_readiness_assess_607` | W8 | i2/entry/readiness.py:617 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_assessment` |
| `w8py_readiness_assess_608` | W8 | i2/entry/readiness.py:618 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_assessment` |
| `w8py_readiness_assess_611` | W8 | i2/entry/readiness.py:621 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_assessment` |
| `w8py_readiness_assess_611_1` | W8 | i2/entry/readiness.py:621 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_assessment` |
| `w8py_readiness_assess_614` | W8 | i2/entry/readiness.py:624 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_assessment` |
| `w8py_readiness_begin_519` | W8 | i2/entry/readiness.py:522 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_begin_528` | W8 | i2/entry/readiness.py:531 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_check_begin_278` | W8 | i2/entry/readiness.py:284 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_frozen_inventory_790` | W8 | i2/entry/readiness.py:797 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Withheld.test_frozen_paths` |
| `w8py_readiness_handoff_document_742` | W8 | i2/entry/readiness.py:749 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_handoff` |
| `w8py_readiness_ledger_497` | W8 | i2/entry/readiness.py:500 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Shaped.test_explicit_history` |
| `w8py_readiness_ledger_497_1` | W8 | i2/entry/readiness.py:500 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Shaped.test_explicit_history` |
| `w8py_readiness_ledger_497_2` | W8 | i2/entry/readiness.py:500 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Shaped.test_explicit_history` |
| `w8py_readiness_ledger_499` | W8 | i2/entry/readiness.py:502 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_ledger_499_1` | W8 | i2/entry/readiness.py:502 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_ledger_503` | W8 | i2/entry/readiness.py:506 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_leftovers_823` | W8 | i2/entry/readiness.py:830 | safety_stop | `i2.tests.entry.test_gate_vectors.Gates.test_leftovers` |
| `w8py_readiness_leftovers_825` | W8 | i2/entry/readiness.py:832 | safety_stop | `i2.tests.entry.test_gate_vectors.Gates.test_leftovers` |
| `w8py_readiness_leftovers_825_1` | W8 | i2/entry/readiness.py:832 | safety_stop | `i2.tests.entry.test_gate_vectors.Gates.test_leftovers` |
| `w8py_readiness_leftovers_839` | W8 | i2/entry/readiness.py:846 | safety_stop | `i2.tests.entry.test_gate_vectors.Gates.test_leftovers` |
| `w8py_readiness_media_us_196` | W8 | i2/entry/readiness.py:206 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_counts` |
| `w8py_readiness_media_us_198` | W8 | i2/entry/readiness.py:208 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_counts` |
| `w8py_readiness_native_usage_332` | W8 | i2/entry/readiness.py:334 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_native_share` |
| `w8py_readiness_native_usage_335` | W8 | i2/entry/readiness.py:337 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_half` |
| `w8py_readiness_refused_542` | W8 | i2/entry/readiness.py:545 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_review_spend_563` | W8 | i2/entry/readiness.py:573 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_review_spend` |
| `w8py_readiness_review_spend_563_1` | W8 | i2/entry/readiness.py:573 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_review_spend` |
| `w8py_readiness_review_spend_564` | W8 | i2/entry/readiness.py:574 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_review_spend` |
| `w8py_readiness_review_spend_567` | W8 | i2/entry/readiness.py:577 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_review_spend_570` | W8 | i2/entry/readiness.py:580 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_ledger_receipts` |
| `w8py_readiness_run_879` | W8 | i2/entry/readiness.py:886 | safety_stop | `i2.tests.entry.test_gate_vectors.Gates.test_time_limit` |
| `w8py_readiness_run_896` | W8 | i2/entry/readiness.py:903 | safety_stop | `i2.tests.entry.test_gate_vectors.Gates.test_time_limit` |
| `w8py_readiness_run_896_1` | W8 | i2/entry/readiness.py:903 | safety_stop | `i2.tests.entry.test_gate_vectors.Gates.test_time_limit` |
| `w8py_readiness_safe_668` | W8 | i2/entry/readiness.py:678 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_stage_process` |
| `w8py_readiness_safe_668_1` | W8 | i2/entry/readiness.py:678 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_stage_process` |
| `w8py_readiness_settle_551` | W8 | i2/entry/readiness.py:554 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_settle` |
| `w8py_readiness_settle_553` | W8 | i2/entry/readiness.py:556 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_settle` |
| `w8py_readiness_settle_556` | W8 | i2/entry/readiness.py:559 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_settle` |
| `w8py_readiness_settle_556_1` | W8 | i2/entry/readiness.py:559 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_settle` |
| `w8py_readiness_state_178` | W8 | i2/entry/readiness.py:173 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_counts` |
| `w8py_readiness_state_179` | W8 | i2/entry/readiness.py:175 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_counts` |
| `w8py_readiness_state_179_1` | W8 | i2/entry/readiness.py:175 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_counts` |
| `w8py_readiness_storage_open_395` | W8 | i2/entry/readiness.py:397 | safety_stop | `i2.tests.entry.test_gate_vectors.Gates.test_storage_snapshot` |
| `w8py_readiness_storage_snapshot_379` | W8 | i2/entry/readiness.py:381 | safety_stop | `i2.tests.entry.test_gate_vectors.Gates.test_storage_snapshot` |
| `w8py_readiness_storage_snapshot_379_1` | W8 | i2/entry/readiness.py:381 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_snapshot` |
| `w8py_readiness_storage_snapshot_379_2` | W8 | i2/entry/readiness.py:381 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_snapshot` |
| `w8py_readiness_storage_snapshot_380` | W8 | i2/entry/readiness.py:382 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_snapshot` |
| `w8py_readiness_storage_snapshot_384` | W8 | i2/entry/readiness.py:386 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_snapshot` |
| `w8py_readiness_suite_704` | W8 | i2/entry/readiness.py:712 | engineering_acceptance | `i2.tests.entry.test_readiness.Transitions.test_stage_process` |
| `w8py_records_events_170` | W8 | i2/entry/records.py:174 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_zero_seal` |
| `w8py_records_events_170_1` | W8 | i2/entry/records.py:174 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_zero_seal` |
| `w8py_records_events_171` | W8 | i2/entry/records.py:175 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_zero_seal` |
| `w8py_records_events_171_1` | W8 | i2/entry/records.py:175 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_zero_seal` |
| `w8py_records_events_171_2` | W8 | i2/entry/records.py:175 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_zero_seal` |
| `w8py_records_events_171_3` | W8 | i2/entry/records.py:175 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_zero_seal` |
| `w8py_records_events_172` | W8 | i2/entry/records.py:176 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_zero_seal` |
| `w8py_records_events_194` | W8 | i2/entry/records.py:198 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_origins` |
| `w8py_records_events_194_1` | W8 | i2/entry/records.py:198 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_origins` |
| `w8py_records_events_194_2` | W8 | i2/entry/records.py:198 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_origins` |
| `w8py_records_events_227` | W8 | i2/entry/records.py:231 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_origins` |
| `w8py_records_events_229` | W8 | i2/entry/records.py:233 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_origins` |
| `w8py_records_events_232` | W8 | i2/entry/records.py:236 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_origins` |
| `w8py_records_events_232_1` | W8 | i2/entry/records.py:236 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_origins` |
| `w8py_records_events_232_2` | W8 | i2/entry/records.py:236 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_origins` |
| `w8py_records_events_238` | W8 | i2/entry/records.py:242 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_origins` |
| `w8py_records_events_243` | W8 | i2/entry/records.py:247 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_origins` |
| `w8py_records_events_246` | W8 | i2/entry/records.py:250 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_origins` |
| `w8py_records_persist_283` | W8 | i2/entry/records.py:288 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_records_persist_284` | W8 | i2/entry/records.py:289 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_entry_sync` |
| `w8py_records_persist_288` | W8 | i2/entry/records.py:293 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_entry_sync` |
| `w8py_records_persist_289` | W8 | i2/entry/records.py:294 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_entry_sync` |
| `w8py_records_persist_290` | W8 | i2/entry/records.py:295 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_entry_sync` |
| `w8py_records_persist_292` | W8 | i2/entry/records.py:297 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_entry_sync` |
| `w8py_records_persist_293` | W8 | i2/entry/records.py:298 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_entry_sync` |
| `w8py_records_persist_294` | W8 | i2/entry/records.py:299 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_entry_sync` |
| `w8py_records_persist_295` | W8 | i2/entry/records.py:300 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_entry_sync` |
| `w8py_records_persist_296` | W8 | i2/entry/records.py:301 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_entry_sync` |
| `w8py_records_read_304` | W8 | i2/entry/records.py:309 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Withheld.test_derivative_seal` |
| `w8py_records_read_304_1` | W8 | i2/entry/records.py:309 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_records_read_306` | W8 | i2/entry/records.py:311 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_records_read_308` | W8 | i2/entry/records.py:313 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_records_read_308_1` | W8 | i2/entry/records.py:313 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_records_read_samples_81` | W8 | i2/entry/records.py:81 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_host` |
| `w8py_records_read_samples_81_1` | W8 | i2/entry/records.py:81 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_host` |
| `w8py_records_read_samples_83` | W8 | i2/entry/records.py:83 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_host` |
| `w8py_records_write_276` | W8 | i2/entry/records.py:281 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_origins` |
| `w8py_release_acknowledged_336` | W8 | i2/entry/release.py:336 | treatment_validity | `i2.tests.entry.test_budget.Extension.test_charged_written_acknowledged` |
| `w8py_release_acknowledged_338` | W8 | i2/entry/release.py:338 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_acknowledged_339` | W8 | i2/entry/release.py:339 | treatment_validity | `i2.tests.entry.test_budget.Extension.test_charged_written_acknowledged` |
| `w8py_release_acknowledged_342` | W8 | i2/entry/release.py:342 | treatment_validity | `i2.tests.entry.test_budget.Extension.test_charged_written_acknowledged` |
| `w8py_release_acknowledgement_59` | W8 | i2/entry/release.py:59 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_acknowledgement_59_1` | W8 | i2/entry/release.py:59 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_acknowledgement_59_2` | W8 | i2/entry/release.py:59 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_acknowledgement_60` | W8 | i2/entry/release.py:60 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_acknowledgement_61` | W8 | i2/entry/release.py:61 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_acknowledgement_61_1` | W8 | i2/entry/release.py:61 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_acknowledgement_61_2` | W8 | i2/entry/release.py:61 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_atomic_40` | W8 | i2/entry/release.py:40 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_publication` |
| `w8py_release_atomic_40_1` | W8 | i2/entry/release.py:40 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_publication` |
| `w8py_release_before_link_298` | W8 | i2/entry/release.py:298 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_before_link_298_1` | W8 | i2/entry/release.py:298 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_check_ready_209` | W8 | i2/entry/release.py:209 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_209_1` | W8 | i2/entry/release.py:209 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_210` | W8 | i2/entry/release.py:210 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_210_1` | W8 | i2/entry/release.py:210 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_211` | W8 | i2/entry/release.py:211 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_211_1` | W8 | i2/entry/release.py:211 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_211_2` | W8 | i2/entry/release.py:211 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_214` | W8 | i2/entry/release.py:214 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_214_1` | W8 | i2/entry/release.py:214 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_215` | W8 | i2/entry/release.py:215 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_215_1` | W8 | i2/entry/release.py:215 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_215_2` | W8 | i2/entry/release.py:215 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_216` | W8 | i2/entry/release.py:216 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_217` | W8 | i2/entry/release.py:217 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_218` | W8 | i2/entry/release.py:218 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_check_ready_219` | W8 | i2/entry/release.py:219 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_ready_auxiliary` |
| `w8py_release_check_ready_220` | W8 | i2/entry/release.py:220 | treatment_validity | `i2.tests.entry.test_release.Qualified.test_ready_names_handoff` |
| `w8py_release_commit_257` | W8 | i2/entry/release.py:257 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_commit_257_1` | W8 | i2/entry/release.py:257 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_commit_259` | W8 | i2/entry/release.py:259 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_commit_266` | W8 | i2/entry/release.py:266 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_commit_269` | W8 | i2/entry/release.py:269 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_commit_269_1` | W8 | i2/entry/release.py:269 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_commit_269_2` | W8 | i2/entry/release.py:269 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_commit_270` | W8 | i2/entry/release.py:270 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_commit_273` | W8 | i2/entry/release.py:273 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_publication` |
| `w8py_release_commit_273_1` | W8 | i2/entry/release.py:273 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_publication` |
| `w8py_release_commit_274` | W8 | i2/entry/release.py:274 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_publication` |
| `w8py_release_extend_302` | W8 | i2/entry/release.py:302 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_extend_315` | W8 | i2/entry/release.py:315 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_extend_315_1` | W8 | i2/entry/release.py:315 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_extend_316` | W8 | i2/entry/release.py:316 | treatment_validity | `i2.tests.entry.test_persistence_vectors.Durability.test_extension_window` |
| `w8py_release_publication_405` | W8 | i2/entry/release.py:405 | treatment_validity | `i2.tests.entry.test_reviewed.Withheld.test_native_loss_before_marker` |
| `w8py_release_publication_405_1` | W8 | i2/entry/release.py:405 | treatment_validity | `i2.tests.entry.test_reviewed.Withheld.test_native_loss_before_marker` |
| `w8py_release_publication_408` | W8 | i2/entry/release.py:408 | treatment_validity | `i2.tests.entry.test_reviewed.Withheld.test_native_loss_before_marker` |
| `w8py_release_publication_409` | W8 | i2/entry/release.py:409 | treatment_validity | `i2.tests.entry.test_reviewed.Withheld.test_native_loss_before_marker` |
| `w8py_release_publication_409_1` | W8 | i2/entry/release.py:409 | treatment_validity | `i2.tests.entry.test_reviewed.Withheld.test_native_loss_before_marker` |
| `w8py_release_publication_409_2` | W8 | i2/entry/release.py:409 | treatment_validity | `i2.tests.entry.test_reviewed.Withheld.test_native_loss_before_marker` |
| `w8py_release_publication_409_3` | W8 | i2/entry/release.py:409 | treatment_validity | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_release_publication_410` | W8 | i2/entry/release.py:410 | treatment_validity | `i2.tests.entry.test_reviewed.Withheld.test_native_loss_before_marker` |
| `w8py_release_publication_411` | W8 | i2/entry/release.py:411 | treatment_validity | `i2.tests.entry.test_reviewed.Withheld.test_native_loss_before_marker` |
| `w8py_release_publication_412` | W8 | i2/entry/release.py:412 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_release_publication_413` | W8 | i2/entry/release.py:413 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Withheld.test_withheld_clean_participants` |
| `w8py_release_publication_413_1` | W8 | i2/entry/release.py:413 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_release_publication_413_2` | W8 | i2/entry/release.py:413 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_replay_replay_152` | W8 | i2/replay/__init__.py:152 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_replay_replay_154` | W8 | i2/replay/__init__.py:154 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_replay_replay_154_1` | W8 | i2/replay/__init__.py:154 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_replay_replay_154_2` | W8 | i2/replay/__init__.py:154 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_replay_replay_154_3` | W8 | i2/replay/__init__.py:154 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_replay_replay_155` | W8 | i2/replay/__init__.py:155 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_replay_replay_157` | W8 | i2/replay/__init__.py:157 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_replay_replay_157_1` | W8 | i2/replay/__init__.py:157 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_replay_replay_157_2` | W8 | i2/replay/__init__.py:157 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_replay_replay_157_3` | W8 | i2/replay/__init__.py:157 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_replay_replay_229` | W8 | i2/replay/__init__.py:229 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_replay_replay_230` | W8 | i2/replay/__init__.py:230 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_replay_replay_233` | W8 | i2/replay/__init__.py:233 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_retention_category_16` | W8 | i2/entry/retention.py:16 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_retention_category_17` | W8 | i2/entry/retention.py:17 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_retention_category_18` | W8 | i2/entry/retention.py:18 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_retention_category_20` | W8 | i2/entry/retention.py:20 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_retention_category_23` | W8 | i2/entry/retention.py:23 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_retention_category_23_1` | W8 | i2/entry/retention.py:23 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_retention_check_33` | W8 | i2/entry/retention.py:33 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_retention_check_34` | W8 | i2/entry/retention.py:34 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_retention_check_38` | W8 | i2/entry/retention.py:38 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_retention_check_39` | W8 | i2/entry/retention.py:39 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_retention_check_39_1` | W8 | i2/entry/retention.py:39 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_retention_check_40` | W8 | i2/entry/retention.py:40 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_retention_check_41` | W8 | i2/entry/retention.py:41 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_retention_check_42` | W8 | i2/entry/retention.py:42 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_retention` |
| `w8py_review_assess_334` | W8 | i2/entry/review.py:334 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_assess_334_1` | W8 | i2/entry/review.py:334 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_assess_335` | W8 | i2/entry/review.py:335 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_assess_341` | W8 | i2/entry/review.py:341 | treatment_validity | `i2.tests.entry.test_joined_review.Joined.test_record_gap` |
| `w8py_review_assess_341_1` | W8 | i2/entry/review.py:341 | treatment_validity | `i2.tests.entry.test_joined_review.Joined.test_record_gap` |
| `w8py_review_assess_342` | W8 | i2/entry/review.py:342 | treatment_validity | `i2.tests.entry.test_joined_review.Joined.test_record_gap` |
| `w8py_review_assess_343` | W8 | i2/entry/review.py:343 | treatment_validity | `i2.tests.entry.test_joined_review.Joined.test_record_gap` |
| `w8py_review_assess_344` | W8 | i2/entry/review.py:344 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_assess_346` | W8 | i2/entry/review.py:346 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_review_endpoint` |
| `w8py_review_assess_350` | W8 | i2/entry/review.py:350 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_review_endpoint` |
| `w8py_review_assess_352` | W8 | i2/entry/review.py:352 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_terminal` |
| `w8py_review_assess_352_1` | W8 | i2/entry/review.py:352 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_terminal` |
| `w8py_review_assess_353` | W8 | i2/entry/review.py:353 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_terminal` |
| `w8py_review_assess_353_1` | W8 | i2/entry/review.py:353 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_terminal` |
| `w8py_review_assess_353_2` | W8 | i2/entry/review.py:353 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_terminal` |
| `w8py_review_assess_356` | W8 | i2/entry/review.py:356 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_terminal` |
| `w8py_review_assess_356_1` | W8 | i2/entry/review.py:356 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_terminal` |
| `w8py_review_assess_356_2` | W8 | i2/entry/review.py:356 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_terminal` |
| `w8py_review_assess_357` | W8 | i2/entry/review.py:357 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_terminal` |
| `w8py_review_assess_365` | W8 | i2/entry/review.py:365 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_assess_369` | W8 | i2/entry/review.py:369 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_assess_375` | W8 | i2/entry/review.py:375 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_terminal` |
| `w8py_review_assess_375_1` | W8 | i2/entry/review.py:375 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_terminal` |
| `w8py_review_frames_79` | W8 | i2/entry/review.py:79 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_doc` |
| `w8py_review_inventory_407` | W8 | i2/entry/review.py:407 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Boundaries.test_doc` |
| `w8py_review_inventory_412` | W8 | i2/entry/review.py:412 | engineering_acceptance | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_inventory_412_1` | W8 | i2/entry/review.py:412 | engineering_acceptance | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_inventory_416` | W8 | i2/entry/review.py:416 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Boundaries.test_doc` |
| `w8py_review_inventory_417` | W8 | i2/entry/review.py:417 | engineering_acceptance | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_load_34` | W8 | i2/entry/review.py:34 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_archive_limits` |
| `w8py_review_load_37` | W8 | i2/entry/review.py:37 | treatment_validity | `i2.tests.entry.test_gate_vectors.Gates.test_archive_limits` |
| `w8py_review_observations_126` | W8 | i2/entry/review.py:126 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_129` | W8 | i2/entry/review.py:129 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_135` | W8 | i2/entry/review.py:135 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_136` | W8 | i2/entry/review.py:136 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_136_1` | W8 | i2/entry/review.py:136 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_138` | W8 | i2/entry/review.py:138 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_138_1` | W8 | i2/entry/review.py:138 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_138_2` | W8 | i2/entry/review.py:138 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_139` | W8 | i2/entry/review.py:139 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_139_1` | W8 | i2/entry/review.py:139 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_140` | W8 | i2/entry/review.py:140 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_140_1` | W8 | i2/entry/review.py:140 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_141` | W8 | i2/entry/review.py:141 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_141_1` | W8 | i2/entry/review.py:141 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_141_2` | W8 | i2/entry/review.py:141 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_142` | W8 | i2/entry/review.py:142 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_144` | W8 | i2/entry/review.py:144 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_145` | W8 | i2/entry/review.py:145 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_149` | W8 | i2/entry/review.py:149 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_149_1` | W8 | i2/entry/review.py:149 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_150` | W8 | i2/entry/review.py:150 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_150_1` | W8 | i2/entry/review.py:150 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_151` | W8 | i2/entry/review.py:151 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_151_1` | W8 | i2/entry/review.py:151 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_152` | W8 | i2/entry/review.py:152 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_155` | W8 | i2/entry/review.py:155 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_155_1` | W8 | i2/entry/review.py:155 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_observations_155_2` | W8 | i2/entry/review.py:155 | endpoint_availability | `i2.tests.entry.test_attestations.Attestations.test_observations` |
| `w8py_review_primary_103` | W8 | i2/entry/review.py:103 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_primary` |
| `w8py_review_primary_107` | W8 | i2/entry/review.py:107 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_primary` |
| `w8py_review_primary_107_1` | W8 | i2/entry/review.py:107 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_primary` |
| `w8py_review_primary_110` | W8 | i2/entry/review.py:110 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_foreign_readback` |
| `w8py_review_primary_113` | W8 | i2/entry/review.py:113 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_handoff_replay` |
| `w8py_review_primary_116` | W8 | i2/entry/review.py:116 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_primary` |
| `w8py_review_primary_116_1` | W8 | i2/entry/review.py:116 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_primary` |
| `w8py_review_primary_119` | W8 | i2/entry/review.py:119 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_primary` |
| `w8py_review_primary_119_1` | W8 | i2/entry/review.py:119 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_primary` |
| `w8py_review_primary_120` | W8 | i2/entry/review.py:120 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_primary` |
| `w8py_review_primary_120_1` | W8 | i2/entry/review.py:120 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_primary` |
| `w8py_review_primary_120_2` | W8 | i2/entry/review.py:120 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_primary` |
| `w8py_review_primary_121` | W8 | i2/entry/review.py:121 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_primary` |
| `w8py_review_primary_97` | W8 | i2/entry/review.py:97 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_primary` |
| `w8py_review_primary_99` | W8 | i2/entry/review.py:99 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_primary` |
| `w8py_review_projection_91_1` | W8 | i2/entry/review.py:91 | treatment_validity | `i2.tests.entry.test_coverage.Coverage.test_projection` |
| `w8py_review_record_gap_327` | W8 | i2/entry/review.py:327 | treatment_validity | `i2.tests.entry.test_joined_review.Joined.test_record_gap` |
| `w8py_review_record_gap_330` | W8 | i2/entry/review.py:330 | treatment_validity | `i2.tests.entry.test_joined_review.Joined.test_record_gap` |
| `w8py_review_resolve_298` | W8 | i2/entry/review.py:298 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_resolve_298_1` | W8 | i2/entry/review.py:298 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_resolve_298_2` | W8 | i2/entry/review.py:298 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_retained_391` | W8 | i2/entry/review.py:391 | engineering_acceptance | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_retained_393` | W8 | i2/entry/review.py:393 | engineering_acceptance | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_retained_393_1` | W8 | i2/entry/review.py:393 | engineering_acceptance | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_retained_394` | W8 | i2/entry/review.py:394 | engineering_acceptance | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_retained_394_1` | W8 | i2/entry/review.py:394 | engineering_acceptance | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_retained_395` | W8 | i2/entry/review.py:395 | engineering_acceptance | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_retained_396` | W8 | i2/entry/review.py:396 | engineering_acceptance | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_retained_397` | W8 | i2/entry/review.py:397 | engineering_acceptance | `i2.tests.entry.test_replay_vectors.Reconstruction.test_retained` |
| `w8py_review_service_references_168` | W8 | i2/entry/review.py:168 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_169` | W8 | i2/entry/review.py:169 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_169_1` | W8 | i2/entry/review.py:169 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_170` | W8 | i2/entry/review.py:170 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_171` | W8 | i2/entry/review.py:171 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_171_1` | W8 | i2/entry/review.py:171 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_171_2` | W8 | i2/entry/review.py:171 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_172` | W8 | i2/entry/review.py:172 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_172_1` | W8 | i2/entry/review.py:172 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_173` | W8 | i2/entry/review.py:173 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_174` | W8 | i2/entry/review.py:174 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_174_1` | W8 | i2/entry/review.py:174 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_175` | W8 | i2/entry/review.py:175 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_175_1` | W8 | i2/entry/review.py:175 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_176` | W8 | i2/entry/review.py:176 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_177` | W8 | i2/entry/review.py:177 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_177_1` | W8 | i2/entry/review.py:177 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_178` | W8 | i2/entry/review.py:178 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_178_1` | W8 | i2/entry/review.py:178 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_179` | W8 | i2/entry/review.py:179 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_service_references_179_1` | W8 | i2/entry/review.py:179 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_service` |
| `w8py_review_sources_44` | W8 | i2/entry/review.py:44 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sources` |
| `w8py_review_sources_44_1` | W8 | i2/entry/review.py:44 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sources` |
| `w8py_review_sources_48` | W8 | i2/entry/review.py:48 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sources` |
| `w8py_review_sources_48_1` | W8 | i2/entry/review.py:48 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sources` |
| `w8py_review_sources_49` | W8 | i2/entry/review.py:49 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sources` |
| `w8py_review_sources_50` | W8 | i2/entry/review.py:50 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sources` |
| `w8py_review_sources_52` | W8 | i2/entry/review.py:52 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sources` |
| `w8py_review_transport_outcome_185` | W8 | i2/entry/review.py:185 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_credit` |
| `w8py_review_transport_outcome_186` | W8 | i2/entry/review.py:186 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_credit` |
| `w8py_review_transport_outcome_186_1` | W8 | i2/entry/review.py:186 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_credit` |
| `w8py_review_transport_outcome_187` | W8 | i2/entry/review.py:187 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_credit` |
| `w8py_review_transport_outcome_187_1` | W8 | i2/entry/review.py:187 | endpoint_availability | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_credit` |
| `w8py_review_validate_proofs_291` | W8 | i2/entry/review.py:291 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_294` | W8 | i2/entry/review.py:294 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_302` | W8 | i2/entry/review.py:302 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_305` | W8 | i2/entry/review.py:305 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_307` | W8 | i2/entry/review.py:307 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_307_1` | W8 | i2/entry/review.py:307 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_310` | W8 | i2/entry/review.py:310 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_313` | W8 | i2/entry/review.py:313 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_315` | W8 | i2/entry/review.py:315 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_315_1` | W8 | i2/entry/review.py:315 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_317` | W8 | i2/entry/review.py:317 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_319` | W8 | i2/entry/review.py:319 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_319_1` | W8 | i2/entry/review.py:319 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_320` | W8 | i2/entry/review.py:320 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_validate_proofs_320_1` | W8 | i2/entry/review.py:320 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_proof` |
| `w8py_review_verify_192` | W8 | i2/entry/review.py:192 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_192_1` | W8 | i2/entry/review.py:192 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_193` | W8 | i2/entry/review.py:193 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_199` | W8 | i2/entry/review.py:199 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_200` | W8 | i2/entry/review.py:200 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_200_1` | W8 | i2/entry/review.py:200 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_204` | W8 | i2/entry/review.py:204 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_209` | W8 | i2/entry/review.py:209 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_209_1` | W8 | i2/entry/review.py:209 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_211` | W8 | i2/entry/review.py:211 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_211_1` | W8 | i2/entry/review.py:211 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_213` | W8 | i2/entry/review.py:213 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_214` | W8 | i2/entry/review.py:214 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_218` | W8 | i2/entry/review.py:218 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_222` | W8 | i2/entry/review.py:222 | endpoint_availability | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_227` | W8 | i2/entry/review.py:227 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_228` | W8 | i2/entry/review.py:228 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_232` | W8 | i2/entry/review.py:232 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_232_1` | W8 | i2/entry/review.py:232 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_232_2` | W8 | i2/entry/review.py:232 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_238` | W8 | i2/entry/review.py:238 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_239` | W8 | i2/entry/review.py:239 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_241` | W8 | i2/entry/review.py:241 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_241_1` | W8 | i2/entry/review.py:241 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_242` | W8 | i2/entry/review.py:242 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_242_1` | W8 | i2/entry/review.py:242 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_243` | W8 | i2/entry/review.py:243 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_243_1` | W8 | i2/entry/review.py:243 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_245` | W8 | i2/entry/review.py:245 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_245_1` | W8 | i2/entry/review.py:245 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_245_2` | W8 | i2/entry/review.py:245 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_246` | W8 | i2/entry/review.py:246 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_246_1` | W8 | i2/entry/review.py:246 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_249` | W8 | i2/entry/review.py:249 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_249_1` | W8 | i2/entry/review.py:249 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_249_2` | W8 | i2/entry/review.py:249 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_249_3` | W8 | i2/entry/review.py:249 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_250` | W8 | i2/entry/review.py:250 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_251` | W8 | i2/entry/review.py:251 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_252` | W8 | i2/entry/review.py:252 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_258` | W8 | i2/entry/review.py:258 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_259` | W8 | i2/entry/review.py:259 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_261` | W8 | i2/entry/review.py:261 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_262` | W8 | i2/entry/review.py:262 | safety_stop | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_263` | W8 | i2/entry/review.py:263 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_266` | W8 | i2/entry/review.py:266 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_269` | W8 | i2/entry/review.py:269 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_272` | W8 | i2/entry/review.py:272 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_272_1` | W8 | i2/entry/review.py:272 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_273` | W8 | i2/entry/review.py:273 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_274` | W8 | i2/entry/review.py:274 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_277` | W8 | i2/entry/review.py:277 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_277_1` | W8 | i2/entry/review.py:277 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_277_2` | W8 | i2/entry/review.py:277 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_278` | W8 | i2/entry/review.py:278 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_278_1` | W8 | i2/entry/review.py:278 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_279` | W8 | i2/entry/review.py:279 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_279_1` | W8 | i2/entry/review.py:279 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_282` | W8 | i2/entry/review.py:282 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_282_1` | W8 | i2/entry/review.py:282 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_review_verify_285` | W8 | i2/entry/review.py:285 | treatment_validity | `i2.tests.entry.test_replay_vectors.Reconstruction.test_verify` |
| `w8py_runner_dispatch_328` | W8 | i2/entry/runner.py:329 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_runner_dispatch_329` | W8 | i2/entry/runner.py:330 | engineering_acceptance | `i2.tests.entry.test_handoff_vectors.Withheld.test_comparison_check` |
| `w8py_runner_dispatch_331` | W8 | i2/entry/runner.py:332 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_runner_dispatch_331_1` | W8 | i2/entry/runner.py:332 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_runner_dispatch_331_2` | W8 | i2/entry/runner.py:332 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_runner_dispatch_332` | W8 | i2/entry/runner.py:333 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_runner_dispatch_334` | W8 | i2/entry/runner.py:335 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_comparison` |
| `w8py_runner_frozen_51` | W8 | i2/entry/runner.py:51 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_runner_frozen_52` | W8 | i2/entry/runner.py:52 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_read_only_inventory` |
| `w8py_runner_frozen_53` | W8 | i2/entry/runner.py:53 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_read_only_inventory` |
| `w8py_runner_frozen_54` | W8 | i2/entry/runner.py:54 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_runner_frozen_54_1` | W8 | i2/entry/runner.py:54 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_runner_frozen_54_2` | W8 | i2/entry/runner.py:54 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_runner_frozen_55` | W8 | i2/entry/runner.py:55 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_adapter_selection` |
| `w8py_runner_media_202` | W8 | i2/entry/runner.py:203 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_barrier_binding` |
| `w8py_runner_media_206` | W8 | i2/entry/runner.py:207 | safety_stop | `i2.tests.entry.test_gate_vectors.Gates.test_barrier_binding` |
| `w8py_runner_media_207` | W8 | i2/entry/runner.py:208 | safety_stop | `i2.tests.entry.test_gate_vectors.Gates.test_barrier_binding` |
| `w8py_runner_media_208` | W8 | i2/entry/runner.py:209 | safety_stop | `i2.tests.entry.test_gate_vectors.Gates.test_barrier_binding` |
| `w8py_runner_media_211_1` | W8 | i2/entry/runner.py:212 | safety_stop | `i2.tests.entry.test_gate_vectors.Gates.test_barrier_binding` |
| `w8py_runner_storage_usage_170` | W8 | i2/entry/runner.py:171 | safety_stop | `i2.tests.entry.test_action_vectors.Actions.test_storage` |
| `w8py_runner_storage_usage_172` | W8 | i2/entry/runner.py:173 | safety_stop | `i2.tests.entry.test_action_vectors.Actions.test_storage` |
| `w8py_runner_storage_usage_173` | W8 | i2/entry/runner.py:174 | safety_stop | `i2.tests.entry.test_action_vectors.Actions.test_storage` |
| `w8py_runner_storage_usage_175` | W8 | i2/entry/runner.py:176 | safety_stop | `i2.tests.entry.test_action_vectors.Actions.test_storage` |
| `w8py_runner_storage_usage_176` | W8 | i2/entry/runner.py:177 | safety_stop | `i2.tests.entry.test_action_vectors.Actions.test_storage` |
| `w8py_runner_storage_usage_178` | W8 | i2/entry/runner.py:179 | safety_stop | `i2.tests.entry.test_action_vectors.Actions.test_storage` |
| `w8py_runner_verified_78` | W8 | i2/entry/runner.py:78 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_barrier_binding` |
| `w8py_runner_verified_80` | W8 | i2/entry/runner.py:80 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_barrier_binding` |
| `w8py_runner_verified_82` | W8 | i2/entry/runner.py:82 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_barrier_binding` |
| `w8py_runner_verified_83` | W8 | i2/entry/runner.py:83 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_runner_verified_84` | W8 | i2/entry/runner.py:84 | engineering_acceptance | `i2.tests.entry.test_deployment.Deployment.test_binding_dispatch` |
| `w8py_runner_verified_85` | W8 | i2/entry/runner.py:85 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_barrier_binding` |
| `w8py_series_callback_197` | W8 | i2/entry/series.py:197 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_callback_197_1` | W8 | i2/entry/series.py:197 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_callback_198` | W8 | i2/entry/series.py:198 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_callback_198_1` | W8 | i2/entry/series.py:198 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_callback_200` | W8 | i2/entry/series.py:200 | treatment_validity | `i2.tests.entry.test_reviewed.History.test_hold` |
| `w8py_series_callback_200_1` | W8 | i2/entry/series.py:200 | treatment_validity | `i2.tests.entry.test_reviewed.History.test_hold` |
| `w8py_series_callback_232` | W8 | i2/entry/series.py:232 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_callback_234` | W8 | i2/entry/series.py:234 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_callback_234_1` | W8 | i2/entry/series.py:234 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_callback_234_2` | W8 | i2/entry/series.py:234 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_commit_188` | W8 | i2/entry/series.py:188 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_commit_189` | W8 | i2/entry/series.py:189 | safety_stop | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_spend_177` | W8 | i2/entry/series.py:177 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_spend_177_1` | W8 | i2/entry/series.py:177 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_spend_178` | W8 | i2/entry/series.py:178 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_spend_179` | W8 | i2/entry/series.py:179 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_spend_182` | W8 | i2/entry/series.py:182 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_spend_182_1` | W8 | i2/entry/series.py:182 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_spend_183` | W8 | i2/entry/series.py:183 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_spend_185` | W8 | i2/entry/series.py:185 | safety_stop | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_step_166` | W8 | i2/entry/series.py:166 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_step_169` | W8 | i2/entry/series.py:169 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_series_step_169_1` | W8 | i2/entry/series.py:169 | treatment_validity | `i2.tests.entry.test_action_vectors.Actions.test_series_transaction` |
| `w8py_setup_archived_143` | W8 | i2/entry/setup.py:143 | treatment_validity | `i2.tests.entry.test_budget.Archive.test_retained` |
| `w8py_setup_archived_143_1` | W8 | i2/entry/setup.py:143 | treatment_validity | `i2.tests.entry.test_budget.Archive.test_retained` |
| `w8py_setup_archived_143_2` | W8 | i2/entry/setup.py:143 | treatment_validity | `i2.tests.entry.test_budget.Archive.test_retained` |
| `w8py_setup_archived_144` | W8 | i2/entry/setup.py:144 | treatment_validity | `i2.tests.entry.test_budget.Archive.test_retained` |
| `w8py_setup_archived_144_1` | W8 | i2/entry/setup.py:144 | treatment_validity | `i2.tests.entry.test_budget.Archive.test_retained` |
| `w8py_setup_archived_148` | W8 | i2/entry/setup.py:148 | treatment_validity | `i2.tests.entry.test_budget.Archive.test_retained` |
| `w8py_setup_archived_148_1` | W8 | i2/entry/setup.py:148 | treatment_validity | `i2.tests.entry.test_budget.Archive.test_retained` |
| `w8py_setup_archived_149` | W8 | i2/entry/setup.py:149 | treatment_validity | `i2.tests.entry.test_budget.Archive.test_retained` |
| `w8py_setup_archived_149_1` | W8 | i2/entry/setup.py:149 | treatment_validity | `i2.tests.entry.test_budget.Archive.test_retained` |
| `w8py_setup_archived_150` | W8 | i2/entry/setup.py:150 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_extension_history` |
| `w8py_setup_archived_150_1` | W8 | i2/entry/setup.py:150 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_extension_history` |
| `w8py_setup_archived_152` | W8 | i2/entry/setup.py:152 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Withheld.test_wrong_archive` |
| `w8py_setup_doc_52` | W8 | i2/entry/setup.py:52 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_doc` |
| `w8py_setup_doc_55` | W8 | i2/entry/setup.py:55 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_doc` |
| `w8py_setup_doc_55_1` | W8 | i2/entry/setup.py:55 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_doc` |
| `w8py_setup_doc_55_2` | W8 | i2/entry/setup.py:55 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_doc` |
| `w8py_setup_extensions_101` | W8 | i2/entry/setup.py:101 | safety_stop | `i2.tests.entry.test_handoff_vectors.Shaped.test_no_extension` |
| `w8py_setup_extensions_108` | W8 | i2/entry/setup.py:108 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_withheld_extension` |
| `w8py_setup_extensions_108_2` | W8 | i2/entry/setup.py:108 | safety_stop | `i2.tests.entry.test_handoff_vectors.Shaped.test_no_extension` |
| `w8py_setup_extensions_108_3` | W8 | i2/entry/setup.py:108 | safety_stop | `i2.tests.entry.test_handoff_vectors.Shaped.test_no_extension` |
| `w8py_setup_extensions_108_4` | W8 | i2/entry/setup.py:108 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_withheld_extension` |
| `w8py_setup_extensions_108_5` | W8 | i2/entry/setup.py:108 | safety_stop | `i2.tests.entry.test_handoff_vectors.Shaped.test_no_extension` |
| `w8py_setup_extensions_111` | W8 | i2/entry/setup.py:111 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_111_1` | W8 | i2/entry/setup.py:111 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_111_2` | W8 | i2/entry/setup.py:111 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_111_3` | W8 | i2/entry/setup.py:111 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_111_4` | W8 | i2/entry/setup.py:111 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_111_5` | W8 | i2/entry/setup.py:111 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_112` | W8 | i2/entry/setup.py:112 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_112_1` | W8 | i2/entry/setup.py:112 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_112_2` | W8 | i2/entry/setup.py:112 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_113` | W8 | i2/entry/setup.py:113 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_113_1` | W8 | i2/entry/setup.py:113 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_114` | W8 | i2/entry/setup.py:114 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_114_1` | W8 | i2/entry/setup.py:114 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_114_2` | W8 | i2/entry/setup.py:114 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_115` | W8 | i2/entry/setup.py:115 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_116` | W8 | i2/entry/setup.py:116 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_116_1` | W8 | i2/entry/setup.py:116 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_116_2` | W8 | i2/entry/setup.py:116 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_118` | W8 | i2/entry/setup.py:118 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_extension_history` |
| `w8py_setup_extensions_118_1` | W8 | i2/entry/setup.py:118 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_extension_history` |
| `w8py_setup_extensions_121` | W8 | i2/entry/setup.py:121 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_extension_history` |
| `w8py_setup_extensions_121_1` | W8 | i2/entry/setup.py:121 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_extension_history` |
| `w8py_setup_extensions_122` | W8 | i2/entry/setup.py:122 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_122_1` | W8 | i2/entry/setup.py:122 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_122_2` | W8 | i2/entry/setup.py:122 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_123` | W8 | i2/entry/setup.py:123 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_123_1` | W8 | i2/entry/setup.py:123 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_124` | W8 | i2/entry/setup.py:124 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_124_1` | W8 | i2/entry/setup.py:124 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_125` | W8 | i2/entry/setup.py:125 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_125_1` | W8 | i2/entry/setup.py:125 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_125_2` | W8 | i2/entry/setup.py:125 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_125_3` | W8 | i2/entry/setup.py:125 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_127` | W8 | i2/entry/setup.py:127 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_127_1` | W8 | i2/entry/setup.py:127 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_127_2` | W8 | i2/entry/setup.py:127 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_127_3` | W8 | i2/entry/setup.py:127 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_87` | W8 | i2/entry/setup.py:87 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_extension_history` |
| `w8py_setup_extensions_88` | W8 | i2/entry/setup.py:88 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_89` | W8 | i2/entry/setup.py:89 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_extension_history` |
| `w8py_setup_extensions_91` | W8 | i2/entry/setup.py:91 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_91_1` | W8 | i2/entry/setup.py:91 | safety_stop | `i2.tests.entry.test_budget.Reconstructed.test_published` |
| `w8py_setup_extensions_95` | W8 | i2/entry/setup.py:95 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_extension_history` |
| `w8py_setup_reconstruct_171` | W8 | i2/entry/setup.py:171 | treatment_validity | `i2.tests.entry.test_reviewed.Withheld.test_native_loss_before_marker` |
| `w8py_setup_reconstruct_172` | W8 | i2/entry/setup.py:172 | treatment_validity | `i2.tests.entry.test_reviewed.Withheld.test_native_loss_before_marker` |
| `w8py_setup_reconstruct_201` | W8 | i2/entry/setup.py:201 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_203` | W8 | i2/entry/setup.py:203 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_205` | W8 | i2/entry/setup.py:205 | treatment_validity | `i2.tests.entry.test_reviewed.Released.test_drain_conflict` |
| `w8py_setup_reconstruct_207` | W8 | i2/entry/setup.py:207 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_208` | W8 | i2/entry/setup.py:208 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_237` | W8 | i2/entry/setup.py:237 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_241` | W8 | i2/entry/setup.py:241 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_241_1` | W8 | i2/entry/setup.py:241 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_242` | W8 | i2/entry/setup.py:242 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_242_1` | W8 | i2/entry/setup.py:242 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_242_2` | W8 | i2/entry/setup.py:242 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_243` | W8 | i2/entry/setup.py:243 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_243_1` | W8 | i2/entry/setup.py:243 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_244` | W8 | i2/entry/setup.py:244 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_245` | W8 | i2/entry/setup.py:245 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_246` | W8 | i2/entry/setup.py:246 | safety_stop | `i2.tests.entry.test_handoff_vectors.Shaped.test_early_exit` |
| `w8py_setup_reconstruct_249` | W8 | i2/entry/setup.py:249 | safety_stop | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_251` | W8 | i2/entry/setup.py:251 | safety_stop | `i2.tests.entry.test_reviewed.Wire.test_proxy_loss` |
| `w8py_setup_reconstruct_253` | W8 | i2/entry/setup.py:253 | safety_stop | `i2.tests.entry.test_reviewed.Wire.test_proxy_loss` |
| `w8py_setup_reconstruct_260` | W8 | i2/entry/setup.py:260 | safety_stop | `i2.tests.entry.test_reviewed.Released.test_role_loss` |
| `w8py_setup_reconstruct_261` | W8 | i2/entry/setup.py:261 | safety_stop | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_262` | W8 | i2/entry/setup.py:262 | safety_stop | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_263` | W8 | i2/entry/setup.py:263 | safety_stop | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_303` | W8 | i2/entry/setup.py:303 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_303_1` | W8 | i2/entry/setup.py:303 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_329` | W8 | i2/entry/setup.py:329 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_revoke_ready` |
| `w8py_setup_reconstruct_329_1` | W8 | i2/entry/setup.py:329 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_revoke_ready` |
| `w8py_setup_reconstruct_330` | W8 | i2/entry/setup.py:330 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_revoke_ready` |
| `w8py_setup_reconstruct_330_1` | W8 | i2/entry/setup.py:330 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_revoke_ready` |
| `w8py_setup_reconstruct_331` | W8 | i2/entry/setup.py:331 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_revoke_ready` |
| `w8py_setup_reconstruct_331_1` | W8 | i2/entry/setup.py:331 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_revoke_ready` |
| `w8py_setup_reconstruct_332` | W8 | i2/entry/setup.py:332 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_revoke_ready` |
| `w8py_setup_reconstruct_332_1` | W8 | i2/entry/setup.py:332 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_revoke_ready` |
| `w8py_setup_reconstruct_333` | W8 | i2/entry/setup.py:333 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_revoke_ready` |
| `w8py_setup_reconstruct_334` | W8 | i2/entry/setup.py:334 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_revoke_ready` |
| `w8py_setup_reconstruct_335` | W8 | i2/entry/setup.py:335 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_revoke_ready` |
| `w8py_setup_reconstruct_337` | W8 | i2/entry/setup.py:337 | treatment_validity | `i2.tests.entry.test_reviewed.Wire.test_arm` |
| `w8py_setup_reconstruct_337_1` | W8 | i2/entry/setup.py:337 | treatment_validity | `i2.tests.entry.test_reviewed.Wire.test_arm` |
| `w8py_setup_reconstruct_339` | W8 | i2/entry/setup.py:339 | treatment_validity | `i2.tests.entry.test_reviewed.Wire.test_arm` |
| `w8py_setup_reconstruct_340` | W8 | i2/entry/setup.py:340 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_failure_before_ready` |
| `w8py_setup_reconstruct_341` | W8 | i2/entry/setup.py:341 | treatment_validity | `i2.tests.entry.test_reviewed.Wire.test_arm` |
| `w8py_setup_reconstruct_346` | W8 | i2/entry/setup.py:346 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_346_1` | W8 | i2/entry/setup.py:346 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_346_2` | W8 | i2/entry/setup.py:346 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Withheld.test_withheld_clean_participants` |
| `w8py_setup_reconstruct_346_3` | W8 | i2/entry/setup.py:346 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Withheld.test_withheld_clean_participants` |
| `w8py_setup_reconstruct_346_4` | W8 | i2/entry/setup.py:346 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Withheld.test_withheld_clean_participants` |
| `w8py_setup_reconstruct_354` | W8 | i2/entry/setup.py:354 | treatment_validity | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_355` | W8 | i2/entry/setup.py:355 | treatment_validity | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_355_1` | W8 | i2/entry/setup.py:355 | treatment_validity | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_356` | W8 | i2/entry/setup.py:356 | treatment_validity | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_356_1` | W8 | i2/entry/setup.py:356 | treatment_validity | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_357` | W8 | i2/entry/setup.py:357 | treatment_validity | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_357_1` | W8 | i2/entry/setup.py:357 | treatment_validity | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_358` | W8 | i2/entry/setup.py:358 | treatment_validity | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_358_1` | W8 | i2/entry/setup.py:358 | treatment_validity | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_359` | W8 | i2/entry/setup.py:359 | treatment_validity | `i2.tests.entry.test_release.Conflicts.test_seal_after_exit` |
| `w8py_setup_reconstruct_359_1` | W8 | i2/entry/setup.py:359 | treatment_validity | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_366` | W8 | i2/entry/setup.py:366 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_after_exit` |
| `w8py_setup_reconstruct_368_1` | W8 | i2/entry/setup.py:368 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_after_exit` |
| `w8py_setup_reconstruct_371` | W8 | i2/entry/setup.py:371 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_371_1` | W8 | i2/entry/setup.py:371 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_371_2` | W8 | i2/entry/setup.py:371 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_372` | W8 | i2/entry/setup.py:372 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_372_1` | W8 | i2/entry/setup.py:372 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_373` | W8 | i2/entry/setup.py:373 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_373_1` | W8 | i2/entry/setup.py:373 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_373_2` | W8 | i2/entry/setup.py:373 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_374` | W8 | i2/entry/setup.py:374 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_375` | W8 | i2/entry/setup.py:375 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_375_1` | W8 | i2/entry/setup.py:375 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_376_1` | W8 | i2/entry/setup.py:376 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_376_2` | W8 | i2/entry/setup.py:376 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_377` | W8 | i2/entry/setup.py:377 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_377_1` | W8 | i2/entry/setup.py:377 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_378` | W8 | i2/entry/setup.py:378 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_378_1` | W8 | i2/entry/setup.py:378 | treatment_validity | `i2.tests.entry.test_budget.Sequence.test_pressure` |
| `w8py_setup_reconstruct_378_2` | W8 | i2/entry/setup.py:378 | treatment_validity | `i2.tests.entry.test_protocol_vectors.Protocol.test_valid_entry` |
| `w8py_setup_reconstruct_392` | W8 | i2/entry/setup.py:392 | treatment_validity | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_396` | W8 | i2/entry/setup.py:396 | treatment_validity | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_397` | W8 | i2/entry/setup.py:397 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_entered_proxy` |
| `w8py_setup_reconstruct_397_1` | W8 | i2/entry/setup.py:397 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_entered_proxy` |
| `w8py_setup_reconstruct_401` | W8 | i2/entry/setup.py:401 | treatment_validity | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_401_1` | W8 | i2/entry/setup.py:401 | treatment_validity | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_403` | W8 | i2/entry/setup.py:403 | treatment_validity | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_403_1` | W8 | i2/entry/setup.py:403 | treatment_validity | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_404` | W8 | i2/entry/setup.py:404 | treatment_validity | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_404_1` | W8 | i2/entry/setup.py:404 | treatment_validity | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_404_2` | W8 | i2/entry/setup.py:404 | treatment_validity | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_407` | W8 | i2/entry/setup.py:407 | treatment_validity | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_408` | W8 | i2/entry/setup.py:408 | treatment_validity | `i2.tests.entry.test_history_vectors.ProxyFence.test_withheld` |
| `w8py_setup_reconstruct_411` | W8 | i2/entry/setup.py:411 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_unstarted_sender` |
| `w8py_setup_reconstruct_411_1` | W8 | i2/entry/setup.py:411 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_unstarted_sender` |
| `w8py_setup_reconstruct_411_2` | W8 | i2/entry/setup.py:411 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_unstarted_sender` |
| `w8py_setup_reconstruct_412` | W8 | i2/entry/setup.py:412 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_unstarted_sender` |
| `w8py_setup_reconstruct_423` | W8 | i2/entry/setup.py:423 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_failure_before_ready` |
| `w8py_setup_reconstruct_423_1` | W8 | i2/entry/setup.py:423 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_failure_before_ready` |
| `w8py_setup_reconstruct_423_2` | W8 | i2/entry/setup.py:423 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_failure_before_ready` |
| `w8py_setup_reconstruct_425` | W8 | i2/entry/setup.py:425 | treatment_validity | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_425_1` | W8 | i2/entry/setup.py:425 | treatment_validity | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_425_2` | W8 | i2/entry/setup.py:425 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Withheld.test_early_readiness` |
| `w8py_setup_reconstruct_425_3` | W8 | i2/entry/setup.py:425 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Withheld.test_early_readiness` |
| `w8py_setup_reconstruct_425_4` | W8 | i2/entry/setup.py:425 | treatment_validity | `i2.tests.entry.test_release.Audit.test_concordant_cause` |
| `w8py_setup_reconstruct_427` | W8 | i2/entry/setup.py:427 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_failure_before_ready` |
| `w8py_setup_reconstruct_427_1` | W8 | i2/entry/setup.py:427 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_failure_before_ready` |
| `w8py_setup_reconstruct_427_3` | W8 | i2/entry/setup.py:427 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_failure_before_ready` |
| `w8py_setup_reconstruct_427_6` | W8 | i2/entry/setup.py:427 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_failure_before_ready` |
| `w8py_setup_reconstruct_427_7` | W8 | i2/entry/setup.py:427 | treatment_validity | `i2.tests.entry.test_history_vectors.Revocation.test_revoke_ready` |
| `w8py_setup_reconstruct_438` | W8 | i2/entry/setup.py:438 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_zero_entry` |
| `w8py_setup_reconstruct_438_1` | W8 | i2/entry/setup.py:438 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_zero_entry` |
| `w8py_setup_reconstruct_438_2` | W8 | i2/entry/setup.py:438 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_zero_entry` |
| `w8py_setup_reconstruct_439` | W8 | i2/entry/setup.py:439 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_zero_entry` |
| `w8py_setup_reconstruct_439_1` | W8 | i2/entry/setup.py:439 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_zero_entry` |
| `w8py_storage_cancel_native_329` | W8 | i2/capture/storage.py:329 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_cancel` |
| `w8py_storage_cancel_native_329_1` | W8 | i2/capture/storage.py:329 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_cancel` |
| `w8py_storage_cancel_native_329_2` | W8 | i2/capture/storage.py:329 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_cancel` |
| `w8py_storage_cancel_native_330` | W8 | i2/capture/storage.py:330 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_cancel` |
| `w8py_storage_cancel_native_330_1` | W8 | i2/capture/storage.py:330 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_cancel` |
| `w8py_storage_charge_287` | W8 | i2/capture/storage.py:287 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_precharge` |
| `w8py_storage_quota_261` | W8 | i2/capture/storage.py:261 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_precharge` |
| `w8py_storage_record_235` | W8 | i2/capture/storage.py:235 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_advance` |
| `w8py_storage_record_235_1` | W8 | i2/capture/storage.py:235 | safety_stop | `i2.tests.entry.test_handoff_vectors.Boundaries.test_advance` |
| `w8py_storage_record_238` | W8 | i2/capture/storage.py:238 | safety_stop | `i2.tests.entry.test_persistence_vectors.Durability.test_precharge` |
| `w8py_suite_prior_64` | W8 | i2/link/suite.py:65 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_failed_first_then_retry` |
| `w8py_suite_prior_64_1` | W8 | i2/link/suite.py:65 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_failed_first_then_retry` |
| `w8py_suite_prior_65` | W8 | i2/link/suite.py:66 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_failed_first_then_retry` |
| `w8py_suite_prior_65_1` | W8 | i2/link/suite.py:66 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_failed_first_then_retry` |
| `w8py_suite_prior_66` | W8 | i2/link/suite.py:67 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_failed_first_then_retry` |
| `w8py_suite_prior_67` | W8 | i2/link/suite.py:68 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_failed_first_then_retry` |
| `w8py_suite_prior_67_1` | W8 | i2/link/suite.py:68 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_failed_first_then_retry` |
| `w8py_suite_prior_68` | W8 | i2/link/suite.py:69 | engineering_acceptance | `i2.tests.entry.test_readiness.Suites.test_failed_first_then_retry` |
| `w8py_suite_reserve_94` | W8 | i2/link/suite.py:95 | engineering_acceptance | `i2.tests.entry.test_gate_vectors.Gates.test_udp_reserve` |
| `w8py_supervisor_abort_261` | W8 | i2/entry/supervisor.py:290 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_unstarted` |
| `w8py_supervisor_abort_261_1` | W8 | i2/entry/supervisor.py:290 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_unstarted` |
| `w8py_supervisor_allocated_428` | W8 | i2/entry/supervisor.py:476 | safety_stop | `i2.tests.entry.test_budget.GaugeRace.test_vanished_file` |
| `w8py_supervisor_allocated_429` | W8 | i2/entry/supervisor.py:477 | safety_stop | `i2.tests.entry.test_budget.SetupObservation.test_scans` |
| `w8py_supervisor_allocated_429_1` | W8 | i2/entry/supervisor.py:477 | safety_stop | `i2.tests.entry.test_budget.SetupObservation.test_scans` |
| `w8py_supervisor_descendants_346` | W8 | i2/entry/supervisor.py:374 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_task_children` |
| `w8py_supervisor_descendants_352` | W8 | i2/entry/supervisor.py:382 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_task_children` |
| `w8py_supervisor_descendants_353` | W8 | i2/entry/supervisor.py:383 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_task_children` |
| `w8py_supervisor_descendants_354` | W8 | i2/entry/supervisor.py:384 | safety_stop | `i2.tests.entry.test_boundaries.Evidence.test_task_children` |
| `w8py_supervisor_descendants_356` | W8 | i2/entry/supervisor.py:389 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_tree` |
| `w8py_supervisor_descriptor_67` | W8 | i2/entry/supervisor.py:67 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_barrier` |
| `w8py_supervisor_descriptor_67_1` | W8 | i2/entry/supervisor.py:67 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_barrier` |
| `w8py_supervisor_descriptor_68` | W8 | i2/entry/supervisor.py:68 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_barrier` |
| `w8py_supervisor_descriptor_69` | W8 | i2/entry/supervisor.py:69 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_barrier` |
| `w8py_supervisor_descriptor_70` | W8 | i2/entry/supervisor.py:70 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_barrier` |
| `w8py_supervisor_descriptor_73` | W8 | i2/entry/supervisor.py:73 | safety_stop | `i2.tests.entry.test_protocol_vectors.Protocol.test_barrier` |
| `w8py_supervisor_guard_563` | W8 | i2/entry/supervisor.py:671 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_guard_pipe` |
| `w8py_supervisor_guard_570` | W8 | i2/entry/supervisor.py:678 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_guard_pipe` |
| `w8py_supervisor_guard_611` | W8 | i2/entry/supervisor.py:720 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_guard_pipe` |
| `w8py_supervisor_guard_612` | W8 | i2/entry/supervisor.py:721 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_guard_pipe` |
| `w8py_supervisor_guard_624` | W8 | i2/entry/supervisor.py:733 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_guard_pipe` |
| `w8py_supervisor_guard_626` | W8 | i2/entry/supervisor.py:735 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_guard_pipe` |
| `w8py_supervisor_output_bytes_453` | W8 | i2/entry/supervisor.py:503 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_tree` |
| `w8py_supervisor_output_bytes_461` | W8 | i2/entry/supervisor.py:511 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_tree` |
| `w8py_supervisor_output_bytes_462` | W8 | i2/entry/supervisor.py:512 | safety_stop | `i2.tests.entry.test_budget.SetupObservation.test_scans` |
| `w8py_supervisor_output_bytes_466` | W8 | i2/entry/supervisor.py:516 | safety_stop | `i2.tests.entry.test_budget.SetupObservation.test_scans` |
| `w8py_supervisor_output_bytes_467` | W8 | i2/entry/supervisor.py:517 | safety_stop | `i2.tests.entry.test_budget.SetupObservation.test_scans` |
| `w8py_supervisor_output_bytes_468_1` | W8 | i2/entry/supervisor.py:518 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_tree` |
| `w8py_supervisor_output_bytes_468_2` | W8 | i2/entry/supervisor.py:518 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_tree` |
| `w8py_supervisor_output_bytes_469` | W8 | i2/entry/supervisor.py:519 | safety_stop | `i2.tests.entry.test_budget.SetupObservation.test_scans` |
| `w8py_supervisor_output_bytes_470` | W8 | i2/entry/supervisor.py:520 | safety_stop | `i2.tests.entry.test_budget.SetupObservation.test_scans` |
| `w8py_supervisor_output_bytes_470_1` | W8 | i2/entry/supervisor.py:520 | safety_stop | `i2.tests.entry.test_budget.SetupObservation.test_scans` |
| `w8py_supervisor_output_bytes_471` | W8 | i2/entry/supervisor.py:521 | safety_stop | `i2.tests.entry.test_budget.SetupObservation.test_scans` |
| `w8py_supervisor_run_290` | W8 | i2/entry/supervisor.py:319 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_signal_at_begin` |
| `w8py_supervisor_run_292` | W8 | i2/entry/supervisor.py:321 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_signal_at_begin` |
| `w8py_supervisor_run_299` | W8 | i2/entry/supervisor.py:328 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_spawn_loop` |
| `w8py_supervisor_run_302` | W8 | i2/entry/supervisor.py:331 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_spawn_loop` |
| `w8py_supervisor_run_303` | W8 | i2/entry/supervisor.py:332 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_spawn_loop` |
| `w8py_supervisor_run_304` | W8 | i2/entry/supervisor.py:333 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_spawn_loop` |
| `w8py_supervisor_run_304_1` | W8 | i2/entry/supervisor.py:333 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_spawn_loop` |
| `w8py_supervisor_run_724` | W8 | i2/entry/supervisor.py:861 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_guard_owner` |
| `w8py_supervisor_run_731` | W8 | i2/entry/supervisor.py:868 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_guard_owner` |
| `w8py_supervisor_safety_stop_287` | W8 | i2/entry/supervisor.py:316 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_signal_at_begin` |
| `w8py_supervisor_safety_stop_288` | W8 | i2/entry/supervisor.py:317 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_signal_at_begin` |
| `w8py_supervisor_safety_stop_289` | W8 | i2/entry/supervisor.py:318 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_signal_at_begin` |
| `w8py_supervisor_spawn_114` | W8 | i2/entry/supervisor.py:130 | safety_stop | `i2.tests.entry.test_supervisor.Launch.test_spawn_guard` |
| `w8py_supervisor_spawn_114_1` | W8 | i2/entry/supervisor.py:130 | safety_stop | `i2.tests.entry.test_supervisor.Launch.test_spawn_guard` |
| `w8py_supervisor_spawn_114_2` | W8 | i2/entry/supervisor.py:130 | safety_stop | `i2.tests.entry.test_supervisor.Launch.test_spawn_guard` |
| `w8py_supervisor_spawn_123` | W8 | i2/entry/supervisor.py:139 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_transfer` |
| `w8py_supervisor_spawn_123_1` | W8 | i2/entry/supervisor.py:139 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_transfer` |
| `w8py_supervisor_spawn_127` | W8 | i2/entry/supervisor.py:143 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_transfer` |
| `w8py_supervisor_spawn_127_1` | W8 | i2/entry/supervisor.py:143 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_transfer` |
| `w8py_supervisor_spawn_130` | W8 | i2/entry/supervisor.py:146 | safety_stop | `i2.tests.entry.test_supervisor.Fds.test_spawn_failure_inventory` |
| `w8py_supervisor_spawn_131_1` | W8 | i2/entry/supervisor.py:147 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_transfer` |
| `w8py_supervisor_spawn_131_2` | W8 | i2/entry/supervisor.py:147 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_transfer` |
| `w8py_supervisor_spawn_131_3` | W8 | i2/entry/supervisor.py:147 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_transfer` |
| `w8py_supervisor_spawn_152` | W8 | i2/entry/supervisor.py:168 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_transfer` |
| `w8py_supervisor_spawn_152_1` | W8 | i2/entry/supervisor.py:168 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_transfer` |
| `w8py_supervisor_spawn_154` | W8 | i2/entry/supervisor.py:170 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_transfer` |
| `w8py_supervisor_spawn_154_1` | W8 | i2/entry/supervisor.py:170 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_transfer` |
| `w8py_supervisor_stop_590` | W8 | i2/entry/supervisor.py:698 | safety_stop | `i2.tests.entry.test_launcher_vectors.Launch.test_guard_pipe` |
| `w8py_timing_first_reports_156` | W8 | i2/replay/timing.py:156 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_timing_first_reports_156_1` | W8 | i2/replay/timing.py:156 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_timing_first_reports_158` | W8 | i2/replay/timing.py:158 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_timing_first_reports_158_1` | W8 | i2/replay/timing.py:158 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_timing_first_reports_158_2` | W8 | i2/replay/timing.py:158 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_timing_first_reports_159` | W8 | i2/replay/timing.py:159 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_timing_init_269` | W8 | i2/replay/timing.py:269 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_timing_init_269_1` | W8 | i2/replay/timing.py:269 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_timing_init_269_2` | W8 | i2/replay/timing.py:269 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_timing_init_269_3` | W8 | i2/replay/timing.py:269 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_timing_init_271` | W8 | i2/replay/timing.py:271 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_no_decision` |
| `w8py_timing_init_271_2` | W8 | i2/replay/timing.py:271 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Withheld.test_complete_decisions` |
| `w8py_timing_init_271_3` | W8 | i2/replay/timing.py:271 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Withheld.test_complete_decisions` |
| `w8py_timing_init_271_4` | W8 | i2/replay/timing.py:271 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Withheld.test_complete_decisions` |
| `w8py_timing_init_271_5` | W8 | i2/replay/timing.py:271 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_no_decision` |
| `w8py_validity_reduce_attempt_228` | W8 | i2/validity/__init__.py:228 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_interval` |
| `w8py_validity_reduce_attempt_228_1` | W8 | i2/validity/__init__.py:228 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_interval` |
| `w8py_validity_reduce_attempt_229` | W8 | i2/validity/__init__.py:229 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_interval` |
| `w8py_validity_reduce_attempt_229_1` | W8 | i2/validity/__init__.py:229 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Shaped.test_inclusive_interval` |
| `w8py_validity_reduce_attempt_230` | W8 | i2/validity/__init__.py:230 | treatment_validity | `i2.tests.entry.test_joined_review.Joined.test_tail` |
| `w8py_validity_reduce_attempt_230_1` | W8 | i2/validity/__init__.py:230 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Withheld.test_shared_hold` |
| `w8py_validity_reduce_attempt_234` | W8 | i2/validity/__init__.py:234 | engineering_acceptance | `i2.tests.entry.test_reviewed.History.test_pending` |
| `w8py_validity_reduce_attempt_234_1` | W8 | i2/validity/__init__.py:234 | engineering_acceptance | `i2.tests.entry.test_reviewed.History.test_pending` |
| `w8py_validity_reduce_attempt_234_2` | W8 | i2/validity/__init__.py:234 | engineering_acceptance | `i2.tests.entry.test_reviewed.History.test_pending` |
| `w8py_validity_reduce_attempt_235` | W8 | i2/validity/__init__.py:235 | engineering_acceptance | `i2.tests.entry.test_reviewed.History.test_pending` |
| `w8py_validity_reduce_attempt_236` | W8 | i2/validity/__init__.py:236 | engineering_acceptance | `i2.tests.entry.test_reviewed.History.test_pending` |
| `w8py_validity_reduce_attempt_236_1` | W8 | i2/validity/__init__.py:236 | engineering_acceptance | `i2.tests.entry.test_reviewed.History.test_pending` |
| `w8py_validity_reduce_attempt_237` | W8 | i2/validity/__init__.py:237 | engineering_acceptance | `i2.tests.replay.test_validity.Validity.test_setup` |
| `w8py_validity_reduce_attempt_254` | W8 | i2/validity/__init__.py:254 | treatment_validity | `i2.tests.entry.test_joined_review.Joined.test_panel` |
| `w8py_validity_reduce_attempt_255` | W8 | i2/validity/__init__.py:255 | treatment_validity | `i2.tests.entry.test_joined_review.Joined.test_panel` |
| `w8py_validity_reduce_attempt_256` | W8 | i2/validity/__init__.py:256 | treatment_validity | `i2.tests.entry.test_joined_review.Joined.test_panel` |
| `w8py_validity_reduce_attempt_257` | W8 | i2/validity/__init__.py:257 | treatment_validity | `i2.tests.entry.test_joined_review.Joined.test_panel` |
| `w8py_validity_reduce_attempt_259` | W8 | i2/validity/__init__.py:259 | treatment_validity | `i2.tests.entry.test_joined_review.Joined.test_panel` |
| `w8py_verify_verify_output_248` | W8 | i2/link/verify.py:248 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_verify_verify_output_249` | W8 | i2/link/verify.py:249 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_verify_verify_output_249_1` | W8 | i2/link/verify.py:249 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_verify_verify_output_249_2` | W8 | i2/link/verify.py:249 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_verify_verify_output_250` | W8 | i2/link/verify.py:250 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_verify_verify_output_251` | W8 | i2/link/verify.py:251 | engineering_acceptance | `i2.tests.entry.test_action_vectors.Actions.test_udp_output` |
| `w8py_verify_verify_stage_240` | W8 | i2/link/verify.py:240 | engineering_acceptance | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_verify_verify_stage_240_1` | W8 | i2/link/verify.py:240 | engineering_acceptance | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_verify_verify_stage_242` | W8 | i2/link/verify.py:242 | engineering_acceptance | `i2.tests.entry.test_timers.Timers.test_capture` |
| `w8py_witnesses_barriers_139` | W8 | i2/entry/witnesses.py:139 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_barriers` |
| `w8py_witnesses_barriers_141` | W8 | i2/entry/witnesses.py:141 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_barriers` |
| `w8py_witnesses_barriers_141_1` | W8 | i2/entry/witnesses.py:141 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_barriers` |
| `w8py_witnesses_barriers_142` | W8 | i2/entry/witnesses.py:142 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_barriers` |
| `w8py_witnesses_barriers_144` | W8 | i2/entry/witnesses.py:144 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_barriers` |
| `w8py_witnesses_barriers_145` | W8 | i2/entry/witnesses.py:145 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_barriers` |
| `w8py_witnesses_barriers_146` | W8 | i2/entry/witnesses.py:146 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_barriers` |
| `w8py_witnesses_barriers_146_1` | W8 | i2/entry/witnesses.py:146 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_barriers` |
| `w8py_witnesses_barriers_148` | W8 | i2/entry/witnesses.py:149 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_barriers` |
| `w8py_witnesses_barriers_149` | W8 | i2/entry/witnesses.py:150 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_barriers` |
| `w8py_witnesses_endpoints_48` | W8 | i2/entry/witnesses.py:48 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_endpoints` |
| `w8py_witnesses_endpoints_51` | W8 | i2/entry/witnesses.py:51 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_endpoints` |
| `w8py_witnesses_endpoints_52` | W8 | i2/entry/witnesses.py:52 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_endpoints` |
| `w8py_witnesses_endpoints_55` | W8 | i2/entry/witnesses.py:55 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_endpoints` |
| `w8py_witnesses_endpoints_56` | W8 | i2/entry/witnesses.py:56 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_endpoints` |
| `w8py_witnesses_host_212` | W8 | i2/entry/witnesses.py:315 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_host` |
| `w8py_witnesses_host_212_1` | W8 | i2/entry/witnesses.py:315 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_host` |
| `w8py_witnesses_host_212_2` | W8 | i2/entry/witnesses.py:315 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_host` |
| `w8py_witnesses_host_217` | W8 | i2/entry/witnesses.py:327 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_host` |
| `w8py_witnesses_host_221` | W8 | i2/entry/witnesses.py:331 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_host` |
| `w8py_witnesses_host_222` | W8 | i2/entry/witnesses.py:332 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_host` |
| `w8py_witnesses_host_223` | W8 | i2/entry/witnesses.py:333 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_host` |
| `w8py_witnesses_meter_21` | W8 | i2/entry/witnesses.py:21 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_disposal` |
| `w8py_witnesses_meter_23` | W8 | i2/entry/witnesses.py:23 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_disposal` |
| `w8py_witnesses_meter_24` | W8 | i2/entry/witnesses.py:24 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_disposal` |
| `w8py_witnesses_meter_26` | W8 | i2/entry/witnesses.py:26 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_disposal` |
| `w8py_witnesses_meter_29` | W8 | i2/entry/witnesses.py:29 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_disposal` |
| `w8py_witnesses_meter_30` | W8 | i2/entry/witnesses.py:30 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_disposal` |
| `w8py_witnesses_meter_35` | W8 | i2/entry/witnesses.py:35 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_disposal` |
| `w8py_witnesses_meter_36` | W8 | i2/entry/witnesses.py:36 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_disposal` |
| `w8py_witnesses_meter_37` | W8 | i2/entry/witnesses.py:37 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_disposal` |
| `w8py_witnesses_meters_157` | W8 | i2/entry/witnesses.py:257 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_157_1` | W8 | i2/entry/witnesses.py:257 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_163` | W8 | i2/entry/witnesses.py:263 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_163_1` | W8 | i2/entry/witnesses.py:263 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_167` | W8 | i2/entry/witnesses.py:267 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_167_1` | W8 | i2/entry/witnesses.py:267 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_174` | W8 | i2/entry/witnesses.py:274 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_174_1` | W8 | i2/entry/witnesses.py:274 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_182` | W8 | i2/entry/witnesses.py:282 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_182_1` | W8 | i2/entry/witnesses.py:282 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_183` | W8 | i2/entry/witnesses.py:283 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_185` | W8 | i2/entry/witnesses.py:285 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_185_1` | W8 | i2/entry/witnesses.py:285 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_186` | W8 | i2/entry/witnesses.py:286 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_186_1` | W8 | i2/entry/witnesses.py:286 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_193` | W8 | i2/entry/witnesses.py:293 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_194` | W8 | i2/entry/witnesses.py:294 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_195` | W8 | i2/entry/witnesses.py:295 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_195_3` | W8 | i2/entry/witnesses.py:295 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_195_4` | W8 | i2/entry/witnesses.py:295 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_197` | W8 | i2/entry/witnesses.py:297 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_199` | W8 | i2/entry/witnesses.py:299 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_199_1` | W8 | i2/entry/witnesses.py:299 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_meters_200` | W8 | i2/entry/witnesses.py:300 | safety_stop | `i2.tests.entry.test_attestations.Attestations.test_meters` |
| `w8py_witnesses_shaped_102` | W8 | i2/entry/witnesses.py:102 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_legs` |
| `w8py_witnesses_shaped_109` | W8 | i2/entry/witnesses.py:109 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_legs` |
| `w8py_witnesses_shaped_114` | W8 | i2/entry/witnesses.py:114 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_legs` |
| `w8py_witnesses_shaped_116` | W8 | i2/entry/witnesses.py:116 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_legs` |
| `w8py_witnesses_shaped_118` | W8 | i2/entry/witnesses.py:118 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_legs` |
| `w8py_witnesses_shaped_120` | W8 | i2/entry/witnesses.py:120 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_legs` |
| `w8py_witnesses_shaped_120_1` | W8 | i2/entry/witnesses.py:120 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_legs` |
| `w8py_witnesses_shaped_120_2` | W8 | i2/entry/witnesses.py:120 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_legs` |
| `w8py_witnesses_shaped_120_3` | W8 | i2/entry/witnesses.py:120 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_legs` |
| `w8py_witnesses_shaped_121` | W8 | i2/entry/witnesses.py:121 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_legs` |
| `w8py_witnesses_shaped_123` | W8 | i2/entry/witnesses.py:123 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_legs` |
| `w8py_witnesses_shaped_127` | W8 | i2/entry/witnesses.py:127 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_legs` |
| `w8py_witnesses_shaped_129` | W8 | i2/entry/witnesses.py:129 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_legs` |
| `w8py_witnesses_sockets_62` | W8 | i2/entry/witnesses.py:62 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_proxy_sockets` |
| `w8py_witnesses_sockets_63` | W8 | i2/entry/witnesses.py:63 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_66` | W8 | i2/entry/witnesses.py:66 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_71` | W8 | i2/entry/witnesses.py:71 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_72` | W8 | i2/entry/witnesses.py:72 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_74` | W8 | i2/entry/witnesses.py:74 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_76` | W8 | i2/entry/witnesses.py:76 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_77` | W8 | i2/entry/witnesses.py:77 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_proxy_sockets` |
| `w8py_witnesses_sockets_77_1` | W8 | i2/entry/witnesses.py:77 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_proxy_sockets` |
| `w8py_witnesses_sockets_77_2` | W8 | i2/entry/witnesses.py:77 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_proxy_sockets` |
| `w8py_witnesses_sockets_78` | W8 | i2/entry/witnesses.py:78 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_79` | W8 | i2/entry/witnesses.py:79 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_79_1` | W8 | i2/entry/witnesses.py:79 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_81` | W8 | i2/entry/witnesses.py:81 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_82` | W8 | i2/entry/witnesses.py:82 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_82_1` | W8 | i2/entry/witnesses.py:82 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_83` | W8 | i2/entry/witnesses.py:83 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_84` | W8 | i2/entry/witnesses.py:84 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_85` | W8 | i2/entry/witnesses.py:85 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_85_1` | W8 | i2/entry/witnesses.py:85 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_witnesses_sockets_87` | W8 | i2/entry/witnesses.py:87 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_proxy_sockets` |
| `w8py_witnesses_sockets_87_1` | W8 | i2/entry/witnesses.py:87 | treatment_validity | `i2.tests.entry.test_handoff_vectors.Boundaries.test_proxy_sockets` |
| `w8py_witnesses_sockets_91` | W8 | i2/entry/witnesses.py:91 | treatment_validity | `i2.tests.entry.test_attestations.Attestations.test_sockets` |
| `w8py_work_init_89` | W8 | i2/replay/work.py:89 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_work_init_89_1` | W8 | i2/replay/work.py:89 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_work_init_89_2` | W8 | i2/replay/work.py:89 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8py_work_init_89_3` | W8 | i2/replay/work.py:89 | treatment_validity | `i2.tests.entry.test_dependencies_vectors.Dependencies.test_terminal` |
| `w8rs_finish_failure` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:191 | treatment_validity | `release::tests::refusal_finish_failure` |
| `w8rs_glue_arm_cause` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:664 | treatment_validity | `i2_glue::tests::refusal_cleanup` |
| `w8rs_glue_bind_cause` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:554 | treatment_validity | `i2_glue::tests::refusal_classes` |
| `w8rs_glue_count` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:676 | treatment_validity | `i2_glue::tests::offline_release_sequence` |
| `w8rs_glue_drain_wait` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:690 | safety_stop | `i2_glue::tests::offline_release_sequence` |
| `w8rs_glue_dry_prepare` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:518 | safety_stop | `i2_glue::tests::refusals_precede_side_effects` |
| `w8rs_glue_handshake_cause` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:560 | treatment_validity | `i2_glue::tests::refusal_classes` |
| `w8rs_glue_lifecycle_b` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:500 | engineering_acceptance | `i2_glue::tests::barrier_wrong_scope` |
| `w8rs_glue_recorder` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:546 | treatment_validity | `i2_glue::tests::offline_release_sequence` |
| `w8rs_glue_refusal_teardown` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:694 | safety_stop | `i2_glue::tests::refusal_cleanup` |
| `w8rs_glue_roster` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:491 | treatment_validity | `i2_glue::tests::refusals_precede_side_effects` |
| `w8rs_glue_route` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:448 | engineering_acceptance | `i2_glue::tests::entry_routing` |
| `w8rs_glue_stamp` | W8 | skew-moq-spike/src/bin/i1_role/main.rs:658 | treatment_validity | `i2_glue::tests::offline_release_sequence` |
| `w8rs_panic_finish` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:181 | safety_stop | `release::tests::terminal_failures_finish` |
| `w8rs_pj_auxiliary` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:56 | safety_stop | `journal::tests::category_budget` |
| `w8rs_pj_durable` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:109 | safety_stop | `journal::tests::final_flush_loss` |
| `w8rs_pj_final_flush` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:104 | safety_stop | `journal::tests::final_flush_loss` |
| `w8rs_pj_finish_reserve` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:51 | safety_stop | `journal::tests::writer_limits_and_prefix` |
| `w8rs_pj_reserve` | W8 | skew-moq-spike/src/bin/i2_proxy/journal.rs:45 | safety_stop | `journal::tests::category_budget` |
| `w8rs_poll_after_withheld` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:491 | treatment_validity | `release::tests::poll_requires_local_ready` |
| `w8rs_poll_own_ready` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:470 | treatment_validity | `release::tests::poll_requires_local_ready` |
| `w8rs_poll_sealed` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:494 | treatment_validity | `release::tests::poll_requires_local_ready` |
| `w8rs_poll_staged` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:497 | treatment_validity | `release::tests::poll_requires_local_ready` |
| `w8rs_poll_withheld` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:496 | treatment_validity | `release::tests::poll_requires_local_ready` |
| `w8rs_px_bind` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:248 | treatment_validity | `release::tests::bind_refusal_sealed` |
| `w8rs_px_bind_defect` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:220 | treatment_validity | `release::tests::bind_refusal_sealed` |
| `w8rs_px_binding` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:188 | treatment_validity | `release::tests::handoff_structure` |
| `w8rs_px_contradiction` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:129 | treatment_validity | `release::tests::fence_after_both_senders` |
| `w8rs_px_event_outcome` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:193 | treatment_validity | `release::tests::handoff_structure` |
| `w8rs_px_event_profile` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:192 | treatment_validity | `release::tests::handoff_structure` |
| `w8rs_px_fault_exit` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:329 | treatment_validity | `release::tests::fence_faults_after_release` |
| `w8rs_px_fault_revocation` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:102 | treatment_validity | `release::tests::fence_faults_after_release` |
| `w8rs_px_fault_withheld` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:71 | treatment_validity | `release::tests::fence_faults_after_release` |
| `w8rs_px_media_time` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:292 | treatment_validity | `release::tests::media_count` |
| `w8rs_px_quiet` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:140 | treatment_validity | `release::tests::fence_after_both_senders` |
| `w8rs_px_ready_defect` | W8 | skew-moq-spike/src/bin/i2_proxy/capture.rs:263 | treatment_validity | `release::tests::ready_defect_stops` |
| `w8rs_px_revoked_stop` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:101 | treatment_validity | `release::tests::revoked_stops_forwarding` |
| `w8rs_px_service` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:160 | treatment_validity | `release::tests::service_golden` |
| `w8rs_px_terminal` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:139 | treatment_validity | `release::tests::sender_identity_time` |
| `w8rs_px_withheld_stop` | W8 | skew-moq-spike/src/bin/i2_proxy/release.rs:56 | treatment_validity | `release::tests::no_send_after_seal` |
| `w8rs_ready_defect` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:214 | treatment_validity | `release::tests::ready_defect_not_withheld` |
| `w8rs_ready_late` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:433 | treatment_validity | `release::tests::ready_ordinary_and_defects` |
| `w8rs_ready_published` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:426 | treatment_validity | `release::tests::ready_ordinary_and_defects` |
| `w8rs_revocation_match` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:531 | treatment_validity | `release::tests::production_start_recheck` |
| `w8rs_single_finish` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:183 | safety_stop | `release::tests::terminal_failures_finish` |
| `w8rs_start_due` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:540 | treatment_validity | `release::tests::observe_release` |
| `w8rs_start_generations` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:566 | treatment_validity | `release::tests::production_start_recheck` |
| `w8rs_start_readback_err` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:570 | treatment_validity | `release::tests::start_refusals` |
| `w8rs_start_recheck` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:229 | treatment_validity | `release::tests::production_start_recheck` |
| `w8rs_start_replaced` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:547 | treatment_validity | `release::tests::start_identity_and_health` |
| `w8rs_start_revocation` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:560 | treatment_validity | `release::tests::production_start_recheck` |
| `w8rs_start_withheld` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:544 | treatment_validity | `release::tests::production_start_recheck` |
| `w8rs_unlive_no_record` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:208 | treatment_validity | `release::tests::unlive_before_ready` |
| `w8rs_unlive_record` | W8 | skew-moq-spike/src/bin/i1_role/release.rs:207 | treatment_validity | `release::tests::unlive_before_ready` |
| `w8rs_w2_count` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:577 | treatment_validity | `integrated::tests::all_arms` |
| `w8rs_w2_external` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:644 | treatment_validity | `integrated::tests::all_arms` |
| `w8rs_w2_grants` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:637 | treatment_validity | `integrated::tests::all_arms` |
| `w8rs_w2_last` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:583 | treatment_validity | `integrated::tests::all_arms` |
| `w8rs_w2_policy` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:641 | treatment_validity | `integrated::tests::all_arms` |
| `w8rs_w2_unlive` | W8 | skew-moq-spike/src/bin/i1_role/integrated/mod.rs:607 | treatment_validity | `integrated::tests::readback_unlive` |
| `w8rss_aggregate` | W8 | i2/entry/witnesses.py:317 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_host` |
| `w8rss_alive` | W8 | i2/entry/supervisor.py:559 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_retry_freshness` |
| `w8rss_allowed` | W8 | i2/entry/supervisor.py:463 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_descriptor` |
| `w8rss_birth` | W8 | i2/entry/supervisor.py:401 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_real_grid` |
| `w8rss_census_exit` | W8 | i2/entry/supervisor.py:394 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_two_census_exits` |
| `w8rss_child` | W8 | i2/entry/supervisor.py:556 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_boundary` |
| `w8rss_child_read` | W8 | i2/entry/supervisor.py:545 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_review_live_read` |
| `w8rss_child_usage` | W8 | i2/entry/supervisor.py:557 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_boundary` |
| `w8rss_count` | W8 | i2/entry/supervisor.py:594 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_boundary` |
| `w8rss_coverage` | W8 | i2/entry/witnesses.py:312 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_host` |
| `w8rss_cpu` | W8 | i2/entry/witnesses.py:320 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_host` |
| `w8rss_descriptor` | W8 | i2/entry/supervisor.py:461 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_descriptor` |
| `w8rss_end` | W8 | i2/entry/supervisor.py:779 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_real_grid` |
| `w8rss_error` | W8 | i2/entry/supervisor.py:592 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_bad_read_evidence` |
| `w8rss_esrch` | W8 | i2/entry/supervisor.py:411 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_exit_race` |
| `w8rss_exit_live` | W8 | i2/entry/supervisor.py:549 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_review_live_read` |
| `w8rss_exit_skip` | W8 | i2/entry/supervisor.py:549 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_two_exits` |
| `w8rss_first` | W8 | i2/entry/supervisor.py:580 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_missing_worker` |
| `w8rss_gauge` | W8 | i2/entry/supervisor.py:662 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_real_grid` |
| `w8rss_gone` | W8 | i2/entry/supervisor.py:539 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_missing_live_child` |
| `w8rss_guard` | W8 | i2/capture/safety.py:47 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_roster` |
| `w8rss_helper` | W8 | i2/entry/supervisor.py:459 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_descriptor` |
| `w8rss_invalid` | W8 | i2/entry/supervisor.py:591 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_bad_read_evidence` |
| `w8rss_joins` | W8 | i2/entry/supervisor.py:807 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_owner_not_reaped` |
| `w8rss_live` | W8 | i2/entry/supervisor.py:413 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_zombie` |
| `w8rss_order` | W8 | i2/entry/supervisor.py:857 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_pin_before_fork` |
| `w8rss_owner` | W8 | i2/entry/supervisor.py:530 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_review_owner` |
| `w8rss_parent` | W8 | i2/entry/supervisor.py:529 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_parent_lost` |
| `w8rss_partial` | W8 | i2/entry/supervisor.py:387 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_partial_children` |
| `w8rss_partial_pin` | W8 | i2/entry/supervisor.py:590 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_failed_scan_keeps_owner` |
| `w8rss_partial_read` | W8 | i2/entry/supervisor.py:591 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_failed_scan_keeps_owner` |
| `w8rss_pass` | W8 | i2/entry/supervisor.py:863 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_real_grid` |
| `w8rss_peak` | W8 | i2/entry/witnesses.py:320 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_host` |
| `w8rss_pin` | W8 | i2/entry/supervisor.py:857 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_pin_before_fork` |
| `w8rss_prior` | W8 | i2/entry/supervisor.py:578 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_missing_live_child` |
| `w8rss_read` | W8 | i2/entry/supervisor.py:531 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_review_owner` |
| `w8rss_replay` | W8 | i2/entry/records.py:98 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_replay_edges` |
| `w8rss_retry` | W8 | i2/entry/supervisor.py:589 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_incomplete_scan` |
| `w8rss_reuse` | W8 | i2/entry/supervisor.py:400 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_generation_reuse` |
| `w8rss_role` | W8 | i2/entry/supervisor.py:462 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_descriptor` |
| `w8rss_role_match` | W8 | i2/entry/supervisor.py:553 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_role_changed` |
| `w8rss_role_save` | W8 | i2/entry/supervisor.py:558 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_role_changed` |
| `w8rss_roster` | W8 | i2/capture/safety.py:47 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_roster` |
| `w8rss_row` | W8 | i2/entry/supervisor.py:605 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_replay_edges` |
| `w8rss_rss` | W8 | i2/entry/witnesses.py:320 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_host` |
| `w8rss_sample_generation` | W8 | i2/entry/supervisor.py:554 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_changed_role_generation` |
| `w8rss_save` | W8 | i2/entry/supervisor.py:536 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_failed_scan_keeps_owner` |
| `w8rss_settle` | W8 | i2/entry/supervisor.py:593 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_teardown_window` |
| `w8rss_source` | W8 | i2/entry/witnesses.py:318 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_host` |
| `w8rss_supervisor_generation` | W8 | i2/entry/supervisor.py:535 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_changed_owner` |
| `w8rss_task` | W8 | i2/entry/supervisor.py:376 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_partial_task_list` |
| `w8rss_unknown` | W8 | i2/entry/supervisor.py:552 | safety_stop | `i2.tests.entry.test_rss.Aggregate.test_unresolved_role` |
| `w8rss_vanish` | W8 | i2/entry/supervisor.py:589 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_vanished_task_file` |
| `w8rss_worker` | W8 | i2/entry/supervisor.py:713 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_real_grid` |
| `w8rss_zombie` | W8 | i2/entry/supervisor.py:397 | safety_stop | `i2.tests.entry.test_rss.RealProcesses.test_zombie` |
| `w8s_arm` | W8 | i2/entry/live.py:394 | engineering_acceptance | `i2.tests.entry.test_budget.RowStorage.test_row_nine_records_usage` |
| `w8s_budget` | W8 | i2/entry/readiness.py:349 | engineering_acceptance | `i2.tests.entry.test_budget.SetupObservation.test_provenance` |
| `w8s_cutoff` | W8 | i2/entry/supervisor.py:520 | engineering_acceptance | `i2.tests.entry.test_budget.SetupObservation.test_scans` |
| `w8s_limits` | W8 | i2/entry/readiness.py:353 | engineering_acceptance | `i2.tests.entry.test_gate_observations.BeforeAdmission.test_observation_fields` |
| `w8s_media_only` | W8 | i2/entry/readiness.py:406 | engineering_acceptance | `i2.tests.entry.test_budget.SetupObservation.test_media_only` |
| `w8s_missing` | W8 | i2/entry/readiness.py:349 | engineering_acceptance | `i2.tests.entry.test_budget.SetupObservation.test_provenance` |
| `w8s_peak` | W8 | i2/entry/supervisor.py:523 | engineering_acceptance | `i2.tests.entry.test_budget.SetupObservation.test_scans` |
| `w8s_peak_field` | W8 | i2/entry/readiness.py:349 | engineering_acceptance | `i2.tests.entry.test_budget.SetupObservation.test_provenance` |
| `w8s_period` | W8 | i2/entry/readiness.py:351 | engineering_acceptance | `i2.tests.entry.test_budget.SetupObservation.test_provenance` |
| `w8s_record` | W8 | i2/entry/runner.py:240 | engineering_acceptance | `i2.tests.entry.test_budget.RowStorage.test_row_nine_records_usage` |
| `w8s_source` | W8 | i2/entry/readiness.py:351 | engineering_acceptance | `i2.tests.entry.test_budget.SetupObservation.test_provenance` |
| `w8s_sum` | W8 | i2/entry/supervisor.py:519 | engineering_acceptance | `i2.tests.entry.test_budget.SetupObservation.test_scans` |
| `w8wall_a` | W8 | i2/entry/readiness.py:261 | engineering_acceptance | `i2.tests.entry.test_readiness.ActiveSpans.test_a_over` |
| `w8wall_b` | W8 | i2/entry/readiness.py:261 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_lifecycle_wall` |
| `w8wall_check` | W8 | i2/entry/q11.py:165 | engineering_acceptance | `i2.tests.entry.test_q11.Series.test_final_gate` |
| `w8wall_dry` | W8 | i2/entry/q11_dry.py:27 | engineering_acceptance | `i2.tests.entry.test_q11.Series.test_dry` |
| `w8wall_durable` | W8 | i2/entry/readiness.py:189 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_lifecycle_wall` |
| `w8wall_entry` | W8 | i2/entry/q11.py:167 | engineering_acceptance | `i2.tests.entry.test_q11.Series.test_final_gate` |
| `w8wall_gap_value` | W8 | i2/entry/readiness.py:195 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_lifecycle_interval` |
| `w8wall_gap_when` | W8 | i2/entry/readiness.py:193 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_lifecycle_interval` |
| `w8wall_op_a_span` | W8 | i2/entry/q11_operator.py:103 | engineering_acceptance | `i2.tests.entry.test_q11_operator.Sequence.test_active` |
| `w8wall_op_b_span` | W8 | i2/entry/q11_operator.py:103 | engineering_acceptance | `i2.tests.entry.test_q11_operator.Sequence.test_active` |
| `w8wall_op_epoch` | W8 | i2/entry/q11_operator.py:65 | engineering_acceptance | `i2.tests.entry.test_q11_operator.Sequence.test_reversed_clock` |
| `w8wall_op_expiry` | W8 | i2/entry/q11_operator.py:63 | engineering_acceptance | `i2.tests.entry.test_q11_operator.Sequence.test_expired` |
| `w8wall_op_gap` | W8 | i2/entry/q11_operator.py:106 | engineering_acceptance | `i2.tests.entry.test_q11_operator.Sequence.test_spans` |
| `w8wall_op_inclusive` | W8 | i2/entry/q11_operator.py:110 | engineering_acceptance | `i2.tests.entry.test_q11_operator.Sequence.test_long_gap` |
| `w8wall_op_parts` | W8 | i2/entry/q11_operator.py:106 | engineering_acceptance | `i2.tests.entry.test_q11_operator.Sequence.test_spans` |
| `w8wall_op_wall` | W8 | i2/entry/q11_operator.py:104 | engineering_acceptance | `i2.tests.entry.test_q11_operator.Sequence.test_long_gap` |
| `w8wall_order` | W8 | i2/entry/readiness.py:286 | engineering_acceptance | `i2.tests.entry.test_readiness.ActiveSpans.test_zero_gap` |
| `w8wall_order_equal` | W8 | i2/entry/readiness.py:286 | engineering_acceptance | `i2.tests.entry.test_readiness.ActiveSpans.test_zero_gap` |
| `w8wall_prefix` | W8 | i2/entry/readiness.py:261 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_lifecycle_wall` |
| `w8wall_spans` | W8 | i2/entry/readiness.py:183 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_lifecycle_interval` |
| `w8wall_sum_equal` | W8 | i2/entry/readiness.py:261 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_lifecycle_interval` |
| `w8wall_through` | W8 | i2/entry/readiness.py:190 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_lifecycle_wall` |
| `w8wall_wall` | W8 | i2/entry/readiness.py:201 | engineering_acceptance | `i2.tests.entry.test_readiness.Ladder.test_lifecycle_interval` |

### Retired edits

Original rows and their dated measurements remain in `i2_migration_history`.

- `w1b_cursor_clean_zero` — The independent CLEAN duration condition already excludes zero elapsed. Positive time with zero production stops regardless of verdict.
- `w5_closing` — The checked binding equates closing_batch_valid and the separately required event validity.
- `w7_control_bytes` — The final wire charge replaces this initial value before use.
- `w7_control_count` — The final object count replaces this initial value before use.
- `w8_q11_begin` — RECORD 13 removes the checker B begin countdown.
- `w8_q11_margin` — RECORD 13 removes the checker settlement forecast.
- `w8_q11op_b_wall` — RECORD 13 removes the continuous operator settlement maximum.
- `w8_q11op_timeout` — RECORD 13 removes the pre-dispatch B timeout. The grant window and epoch check remain.
- `w8c_lifecycle_interval` — RECORD 13 removes the A begin to B result maximum. The interval remains diagnostic.
- `w8c_lifecycle_remaining` — RECORD 13 removes the planned B allowance at the locked spend.
- `w8py_deployment_bind_139_1` — RECORD 13 removes the preliminary B begin cutoff.
- `w8py_deployment_bind_139_3` — RECORD 13 removes the upper equality boundary for preliminary B begin.
