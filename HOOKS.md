# I1 hook register v3.2

Phase C recorded 130 Rust and 160 Python single edits. Step 7 preparation adds two native recorder edits, bringing that generation to 292. Each failed its named test in its recorded batch. Six families of decisions or proofs remain deferred. One edit keeps P06 as a historical compatibility test.

The two additional controls and edits are under `step7_prep/rustPrep/`. The targeted runner `step7_prep/mutation.py` uses the recorder test only. The original 290 results belong to phase C. The I1-LITE section adds the 108 edits tested for §1 of v3.2. The machine register now has 400 entries. Historical controls remain historical. Source lines below refer to the current tree.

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
| C2 | i1/evidence.py:627 | Continuous IO and receiver absence proof. Observed presence and gaps are retained. Only fixtures use sealed negatives. |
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
| successful_open | T/session/wiring/output.rs:209 | `self.opened(alias,u64::from(s.id()),id_gr…` → delete | live_dual_role_and_ranges | rustC0 |
| live_range | Q/streams/state.rs:179 | `stream.pending.i1_range(lo, hi)` → `(0,0)` | live_dual_role_and_ranges | rustC1 |
| raw_accept | T/session/wiring.rs:391 | `self.event(json!({"kind":"raw_accept","st…` → delete | live_dual_role_and_ranges | rustC2 |
| raw_prefix | T/session/wiring.rs:403 | `guard.0.event(json!({"kind":"prefix_read"…` → delete | live_dual_role_and_ranges | rustC3 |
| direct_read | T/session/reader.rs:223 | `if self.trace.is_some() && self.buffer.is…` → `if false` | review_short_clean_report_stream | rustC0 |
| limit_evidence | T/session/request_id.rs:84 | `"peer_limit":send.peer_max` → `"peer":send.peer_max` | review_short_clean_report_stream | rustC1 |
| duplicate_before_allocation | T/session/subscriber.rs:440 | `if ids.link().is_some() && self.subscribe…` → `if false && self.subscriber_names` | live_dual_role_and_ranges | rustC2 |
| origin | T/session/wiring.rs:257 | `!Arc::ptr_eq(track,&r.track)` → `false` | actual_origin_and_held_validation | rustC3 |
| reader_join | T/session/subscriber.rs:909 | `if !r.validated &#124;&#124;` → `if false &&` | actual_origin_and_held_validation | rustC0 |
| suffix | T/session/wiring.rs:337 | `if count!=n &&` → `if false &&` | review_short_clean_report_stream | rustC1 |
| child_result | T/i1/fanout.rs:410 | `if failed{return Err("child failure");}` → delete | owner_failure_abort_and_join_budget | rustC2 |
| declared_size | T/session/wiring.rs:123 | `if self.catalogue.get().and_then(&#124;t&…` → `if false` | declared_size_before_allocation | rustC3 |
| gate_cursor | T/i1/gate.rs:439 | `self.crossing=Some((key,cursor));` → delete | review_d_crossing_and_drop | rustC0 |
| drop_release | T/session/wiring/output.rs:33 | `g.cancel(key,now)?;` → delete | review_d_crossing_and_drop | rustC1 |
| sample_clock | Q/stats.rs:226 | `SAMPLE_CLOCK.with(&#124;c&#124; c.get().m…` → `None` | live_dual_role_and_ranges | rustC2 |
| queue_accounting | T/session/wiring/meter.rs:108 | `p[0]+=writer;` → delete | live_dual_role_and_ranges | rustC3 |
| observer_correlation | T/session/wiring/output.rs:71 | `raw::ConnectionStats::i1_poll(poll,` → `raw::ConnectionStats::i1_poll(0,` | live_dual_role_and_ranges | rustC0 |
| failure_seal | T/i1/record.rs:167 | `if bytes.len()<=RESERVE` → `if false` | reserved_seal_on_consumer_failure | rustC1 |
| pack_snapshot | T/i1/record.rs:61 | Start a new slot for every record | stalled_snapshot_and_sticky_queue_loss | rustPrep |
| overflow_evidence | T/i1/record.rs:65 | Delete the queue loss marker | stalled_snapshot_and_sticky_queue_loss | rustPrep |
| drain_commit | T/session/wiring.rs:340 | `self.drained(66)?;` → delete | live_dual_role_and_ranges | rustC2 |
| terminal_evidence | T/session/wiring.rs:407 | `guard.2=true;` → `guard.2=false;` | live_dual_role_and_ranges | rustC3 |
| fence_count | T/session/wiring.rs:248 | `let count=all.get(&alias).map_or(0,&#124;…` → `let count=0;` | live_dual_role_and_ranges | rustC0 |
| handoff | T/session/wiring/output.rs:237 | `"kind":"handoff"` → `"kind":"missing_handoff"` | live_dual_role_and_ranges | rustC1 |
| priority | T/session/wiring/output.rs:221 | `"kind":"priority"` → `"kind":"missing_priority"` | live_dual_role_and_ranges | rustC2 |
| stop | T/session/wiring/output.rs:171 | `"kind":"stopped"` → `"kind":"missing_stop"` | live_dual_role_and_ranges | rustC3 |
| locked_revocation | T/session/wiring/interlock.rs:21 | `lock.lock()?;` → delete | locked_revocation | rustC0 |
| generator | T/session/wiring/meter.rs:131 | `"kind":"generator"` → `"kind":"no_generator"` | live_dual_role_and_ranges | rustC1 |
| gate_input | T/i1/fanout.rs:88 | `if valid{"gate_input"}` → `if valid{"omitted"}` | namespace_leases_partial_latches_and_sparse_resume | rustC2 |
| disconnect | T/i1/fanout.rs:134 | `"kind":"disconnect"` → `"kind":"omitted"` | namespace_leases_partial_latches_and_sparse_resume | rustC3 |
| receiver_inventory | T/session/wiring.rs:277 | `"kind":"receiver_inventory"` → `"kind":"omitted"` | namespace_leases_partial_latches_and_sparse_resume | rustC0 |
| attested | T/i1/fanout.rs:320 | `link.attested();` → delete | namespace_leases_partial_latches_and_sparse_resume | rustC1 |
| suffix_ledger | T/session/wiring.rs:327 | `"kind":"report_suffix"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC2 |
| peer_stop | N/i1_socket.rs:161 | `let stopped=s.peer_cut.contains(&t.destin…` → `let stopped=false;` | peer_cut_and_unread | rustC3 |
| send_error | N/i1_socket.rs:168 | `result } fn poll_recv` → `Ok(()) } fn poll_recv` | peer_cut_and_unread | rustC0 |
| unread | N/i1_socket.rs:123 | `s.receive(&meta,true)` → `s.receive(&meta,false)` | peer_cut_and_unread | rustC1 |
| fin_serialization | T/session/wiring/output.rs:151 | `let _meter=self.link.meter.lock().unwrap();` → delete | live_dual_role_and_ranges | rustC2 |
| gate_poll | T/session/wiring/output.rs:113 | `"kind":"gate_poll"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC3 |
| writer_summary | T/session/wiring/output.rs:56 | `"kind":"poll_totals"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC0 |
| writer_interval | T/session/wiring/meter.rs:223 | `"kind":"writer_interval"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC1 |
| control_offer | T/session/writer.rs:50 | `"kind":"control_offer"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC2 |
| control_progress | T/session/writer.rs:59 | `"kind":"control_progress"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC3 |
| ingress_reservation | T/session/wiring.rs:127 | `"kind":"declared"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC0 |
| lease_return | T/i1/fanout.rs:379 | `namespace_link.revoke("namespace closed");` → delete | namespace_leases_partial_latches_and_sparse_resume | rustC1 |
| clone | T/i1/fanout.rs:226 | `"kind":"clone_state"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC2 |
| charge | T/i1/fanout.rs:229 | `"kind":"charge"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC3 |
| gate_attach | T/i1/fanout.rs:123 | `link.attach_gate(c.owner.clone()).map_err…` → delete | visual_gate_to_native_output | rustC0 |
| attestation | T/i1/fanout.rs:316 | `"kind":"attestation"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC1 |
| media_bound | T/session/wiring/meter.rs:63 | `if self.media_bytes+n>96*1024*1024` → `if false` | aggregate_logical_budget | rustC2 |
| opt_in | T/session/request_id.rs:109 | `if !self.observing(){return Ok(None);}` → delete | competing_producers_and_budget | rustC3 |
| accept_failure | T/session/wiring.rs:386 | `self.revoke("accept failed");` → delete | live_dual_role_and_ranges | rustC0 |
| io_abort | T/session/wiring.rs:425 | `if !self.2{self.0.event` → `if false{self.0.event` | live_dual_role_and_ranges | rustC1 |
| wake_registration | T/session/wiring/output.rs:110 | `gate.wait_writer(key,&w);` → delete | disconnect_wakes_pending_writer | rustC2 |
| wake_release | T/i1/gate.rs:269 | `w.wake();` → delete | disconnect_wakes_pending_writer | rustC3 |
| pressure_commit | T/session/wiring.rs:317 | `}else if n==120{` → `}else if false{` | pressure_commit_without_selector | rustC0 |
| fin | T/session/wiring/output.rs:155 | `"kind":"fin"` → `"kind":"missing_fin"` | live_dual_role_and_ranges | rustC1 |
| raw_magic | T/session/wiring.rs:401 | `if bytes.as_ref()!=[b]` → `if false` | round_two_prefix_and_cancel | rustC2 |
| incoming_route | T/session/mod.rs:971 | `l.check(&msg,true).inspect_err(&#124;_&#1…` → delete | incoming_route_and_completion | rustC3 |
| egress_route | T/session/request_id.rs:128 | `l.check(&msg,false).inspect_err(&#124;_&#…` → delete | endpoint_guards | rustC0 |
| fence_guard | T/session/wiring.rs:239 | `self.finished.lock().unwrap().contains(&a…` → `false` | endpoint_guards | rustC1 |
| peer_identity | T/session/wiring.rs:174 | `native.remote_address()!=self.peer` → `false` | round_two_peer | rustC2 |
| namespace_setup | T/session/mod.rs:846 | `wiring::setup("encoded","server",our_max_…` → `let _=our_max_request_id;` | live_namespace_and_encode_failure | rustC3 |
| terminal_reset | T/session/wiring/output.rs:42 | `s.reset(raw::VarInt::from_u32(0x10c)).is_…` → `true` | interrupted_native_stream | rustC0 |
| control_priority_client | T/session/mod.rs:655 | `control_send.set_priority(CONTROL_STREAM_…` → `let _=&control_send;` | live_namespace_and_encode_failure | rustC1 |
| data_priority_set | T/session/wiring/output.rs:219 | `stream.set_priority(installed).map_err(&#…` → delete | live_dual_role_and_ranges | rustC2 |
| handoff_readback | T/session/wiring/output.rs:142 | `out.stream.as_ref().unwrap().priority().m…` → `installed` | interrupted_native_stream | rustC3 |
| io_error | T/session/wiring.rs:430 | `if let Err(e)=res{error.get_or_insert(e);}` → `let _=res;` | endpoint_guards | rustC0 |
| queue_cancel | T/session/wiring/output.rs:43 | `meter.abandon(key,Some(s.id().into()),res…` → delete | interrupted_native_stream | rustC1 |
| completion_guard | T/session/subscriber.rs:912 | `if link.completion.lock().unwrap().keys()…` → `if false` | incoming_route_and_completion | rustC2 |
| control_priority_server | T/session/mod.rs:776 | `control_send.set_priority(CONTROL_STREAM_…` → `let _=&control_send;` | live_namespace_and_encode_failure | rustC3 |
| wt_path | T/session/wiring.rs:162 | `path=="/"` → `true` | endpoint_guards | rustC0 |
| wt_query | T/session/wiring.rs:162 | `query.is_none()` → `true` | endpoint_guards | rustC1 |
| wt_protocol | T/session/wiring.rs:162 | `protocol==Some("moqt-16")` → `true` | endpoint_guards | rustC2 |
| controller | T/session/wiring.rs:162 | `cc==if self.relay {"cubic"} else {"bbr"}` → `true` | endpoint_guards | rustC3 |
| raw_cap | T/session/wiring.rs:374 | `count<16384` → `true` | endpoint_guards | rustC0 |
| raw_duplicate | T/session/wiring.rs:374 | `self.active.lock().unwrap().insert(id)` → `true` | endpoint_guards | rustC1 |
| connection_event | T/session/wiring.rs:170 | `"kind":"connection"` → `"kind":"omitted"` | live_namespace_and_encode_failure | rustC2 |
| limits_event | T/session/request_id.rs:84 | `"kind":"limits"` → `"kind":"omitted"` | live_namespace_and_encode_failure | rustC3 |
| control_priority_event | T/session/wiring.rs:106 | `"kind":"control_priority"` → `"kind":"omitted"` | live_namespace_and_encode_failure | rustC0 |
| lookup_event | T/session/wiring.rs:260 | `"kind":"lookup"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC1 |
| report_event | T/session/wiring.rs:322 | `"kind":"report"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC2 |
| io_stopped_event | T/session/wiring.rs:486 | `"kind":"io_stopped"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC3 |
| poll_event | T/session/wiring/output.rs:95 | `"kind":"poll"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC0 |
| cancel_handle | T/session/subscribe.rs:294 | `r.life.cancelled=true;` → delete | handle_drop_fence_and_done_audit | rustC1 |
| producer_close | T/session/subscriber.rs:891 | `r.life.close(fence)?;` → delete | handle_drop_fence_and_done_audit | rustC2 |
| done_count | T/session/wiring.rs:59 | `if count<self.ids.len() as u64` → `if false` | invalid_report_route_wire_delta_and_alias | rustC3 |
| cancel_clone | T/i1/fanout.rs:133 | `g.disconnect(at)?;` → delete | round_two_prefix_and_cancel | rustC0 |
| cancel_unclaimed | T/i1/fanout.rs:137 | `l.cancel_queued(None);` → delete | round_two_prefix_and_cancel | rustC1 |
| abandon_event | T/session/wiring/meter.rs:159 | `"kind":"abandon"` → `"kind":"omitted"` | round_two_prefix_and_cancel | rustC2 |
| dispatch_clone | T/i1/fanout.rs:145 | `clone.tracks.visual(key,bytes)?;` → delete | visual_gate_to_native_output | rustC3 |
| lease_acquire | T/i1/fanout.rs:387 | `self.leases.push(h);` → `drop(h);` | namespace_leases_partial_latches_and_sparse_resume | rustC0 |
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
| owner_join | T/i1/fanout.rs:408 | `"kind":"owner_join"` → `"kind":"missing"` | namespace_leases_partial_latches_and_sparse_resume | rustC3 |
| fin_action | T/session/wiring/output.rs:147 | `let finished=stream.finish().is_ok();` → `let finished=true;` | interrupted_native_stream | rustC0 |
| lag_guard | T/i1.rs:132 | `i.saturating_sub(2)` → `i.saturating_sub(1)` | lag_is_offline_only | rustC1 |
| commit_cutoff | T/i1.rs:133 | `c.commit_us <= cutoff` → `c.commit_us < cutoff` | lag_is_offline_only | rustC2 |
| candidate | T/i1.rs:134 | `eligible.last()` → `eligible.first()` | lag_is_offline_only | rustC3 |
| observer_join | T/session/wiring/output.rs:184 | `"kind":"observer_join"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC0 |
| observer_drain | T/session/wiring.rs:484 | `if let Err(e)=l.join_observers().await{er…` → delete | live_dual_role_and_ranges | rustC1 |
| positive_range | T/session/wiring/meter.rs:215 | `"kind":"pending_range"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC2 |
| owner_abort | T/i1/fanout.rs:411 | `&#124;&#124;cancelled&#124;&#124;` → `&#124;&#124;` | cancelled_owner_cannot_clear | rustC3 |
| read_control | T/session/wiring.rs:105 | `let installed=raw::ConnectionStats::i1_ta…` → `let installed=None;` | live_namespace_and_encode_failure | rustC0 |
| check_grants | T/session/wiring/meter.rs:229 | `grants[..4]!=[16384;4]` → `false` | installed_grant_in_each_direction | rustC1 |
| check_overflow | T/session/wiring/meter.rs:229 | `&#124;&#124; lost>0` → delete | installed_grant_in_each_direction | rustC2 |
| report_sample | T/session/wiring/meter.rs:123 | `"kind":"report_sample"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC3 |
| live_writer | T/session/wiring/output.rs:97 | `"live":live` → `"live":false` | live_dual_role_and_ranges | rustC0 |
| flow_denial | Q/streams/mod.rs:269 | `self.state.i1.deny(cause, self.id.into());` → delete | grants_release_and_reset | rustC1 |
| flow_connection | Q/streams/mod.rs:266 | `self.state.max_data <= self.state.data_sent` → `false` | grants_release_and_reset | rustC2 |
| flow_stream | Q/streams/mod.rs:267 | `stream.max_data <= stream.pending.offset()` → `false` | grants_release_and_reset | rustC3 |
| flow_local | Q/streams/mod.rs:268 | `self.state.send_window <= self.state.unac…` → `false` | grants_release_and_reset | rustC0 |
| priority_actual | Q/streams/mod.rs:369 | `i1_installed(stream.priority)` → `i1_installed(0)` | live_namespace_and_encode_failure | rustC1 |
| priority_install | Q/streams/mod.rs:368 | `stream.priority = priority;` → delete | live_namespace_and_encode_failure | rustC2 |
| payload_meter | T/session/wiring/meter.rs:80 | `job.accepted+=n;` → delete | live_dual_role_and_ranges | rustC3 |
| typed_raw | T/session/wiring.rs:356 | `=>"integrity"` → `=>"unresolved"` | round_two_prefix_and_cancel | rustC0 |
| next_stream | Q/streams/mod.rs:50 | `self.state.i1.record(tag, dir as u64, nex…` → delete | grants_release_and_reset | rustC1 |
| read_credit | i1/checker.py:124 | `data["read"] <= drain and first` → `at <= drain and first` | i1.test_fix.Review.test_P01 | pythonC0 |
| raw_bijection | i1/evidence.py:493 | `elif sender!=sid:` → `elif False:` | i1.test_fix.Review.test_P02 | pythonC1 |
| sender_join | i1/evidence.py:491 | `if sender is None:` → `if False:` | i1.test_fix.Review.test_P02 | pythonC0 |
| accepted_prefix | i1/evidence.py:524 | `m.get("accepted",0)<n.objects[key]["app_B"]` → `False` | i1.test_fix.Review.test_P02 | pythonC1 |
| fin_result | i1/evidence.py:415 | `x["ok"] is True,"failed FIN"` → `True,"failed FIN"` | i1.test_fix.Review.test_P02 | pythonC0 |
| encode_failure | i1/evidence.py:246 | `require(x["encodable"] is True and stage in` → `require(True or stage in` | i1.test_fix.Review.test_P02 | pythonC1 |
| peer_limit | i1/evidence.py:239 | `x.get("peer_limit")==100` → `True` | i1.test_fix.Review.test_P02 | pythonC0 |
| opener_fence | i1/evidence.py:298 | `require(k not in self.fences and x["count"]` → `require(True or x["count"]` | i1.test_fix.Review.test_P02 | pythonC1 |
| class_priority | i1/evidence.py:328 | `x["wire"]==int(1<alias<66)` → `True` | i1.test_fix.Review.test_P02 | pythonC0 |
| io_balance | i1/evidence.py:281 | `not any(t==tag for t,_ in n.live_tasks)` → `True` | i1.test_fix.Review.test_P02 | pythonC1 |
| lease_balance | i1/evidence.py:471 | `if self.tasks or self.leases:` → `if self.tasks:` | i1.test_fix.Review.test_P02 | pythonC0 |
| retire_before_lookup | i1/evidence.py:325 | `and not self.stages.get((tag,key[1]))` → delete | i1.test_fix.Review.test_P02 | pythonC1 |
| open_stage | i1/native.py:406 | `(tag,poll) in self.evidence.open_polls and` → delete | i1.test_fix.Review.test_P02 | pythonC0 |
| report_order | i1/native.py:342 | `require(record["sample_us"]` → `require(True or record["sample_us"]` | i1.test_fix.Review.test_P02 | pythonC1 |
| generation | i1/evidence.py:660 | `if must and key not in self.generated:` → `if False:` | i1.test_fix.Review.test_P03 | pythonC0 |
| sampling | i1/evidence.py:665 | `if not set(range(n.ctx.t0_us,n.end,10000))` → `if False and not set(range(n.ctx.t0_us,n.…` | i1.test_fix.Review.test_P03 | pythonC1 |
| socket_inventory | i1/evidence.py:582 | `if tag not in self.socket:` → `if False:` | i1.test_fix.Review.test_P03 | pythonC0 |
| launcher_chain | i1/launch_audit.py:107 | `launcher_chain=seal.get("chain")` → `launcher_chain=summary.get("launcher_chai…` | i1.test_fix.Review.test_P04b | pythonC1 |
| safety | i1/launch_audit.py:36 | `for field in ("rss_B", "output_B"):` → `for field in ("output_B",):` | i1.test_fix.Review.test_P04c | pythonC0 |
| sync_order | i1/launch.py:432 | `commits[0][4].get("synced",doc["at"])` → `doc["at"]` | i1.test_fix.Review.test_P05 | pythonC1 |
| prerequisites | i1/checker.py:287 | `REQUIRED[slot] <= bits.keys()` → `True` | i1.test_fix.Review.test_P06 | pythonC0 |
| suffix_size | i1/reductions.py:298 | `and offset+offered <= size(j)` → delete | i1.test_fix.Review.test_P07 | pythonC1 |
| writer_coverage | i1/reductions.py:340 | `row["claim"] &= row["continuous"]` → `pass` | i1.test_fix.Review.test_P07 | pythonC0 |
| delayed_origin | i1/reductions.py:58 | `candidates and candidates.pop(0) <= stamp` → `True` | i1.test_fix.Review.test_P08 | pythonC1 |
| pending_cross | i1/accounting.py:139 | `self.crossing.append((seq, start, end, of…` → `pass` | i1.test_fix.Review.test_P09 | pythonC0 |
| serial_poll | i1/reductions.py:121 | `poll is None or kind in ("timer","interru…` → `True` | i1.test_fix.Review.test_P10 | pythonC1 |
| reverse_id | i1/reductions.py:149 | `("up",packet) not in arrivals` → `True` | i1.test_fix.Review.test_reverse_identity_and_timer_independently | pythonC0 |
| reverse_head | i1/reductions.py:193 | `+([reverse[0][1]] if reverse else [])` → delete | i1.test_fix.Review.test_reverse_identity_and_timer_independently | pythonC1 |
| sealed_residual | i1/reductions.py:486 | `complete and str(exc)=="unresolved"` → `False` | i1.test_fix.Review.test_P12 | pythonC0 |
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
| uni_boundary | i1/evidence.py:638 | `or self.io_cut.get(tag,0)<self.n.end` → delete | i1.test_c.ReviewC.test_N02 | pythonC0 |
| orphan_rx | i1/evidence.py:638 | `tag in self.bad_rx or` → delete | i1.test_c.ReviewC.test_N02 | pythonC1 |
| live_label | i1/native.py:492 | `out[label] = "not_observed_by_cutoff"` → `out[label] = "absent"` | i1.test_c.ReviewC.test_N02 | pythonC0 |
| sender_time | i1/evidence.py:520 | `if m["read"]<start:` → `if False:` | i1.test_c.ReviewC.test_N03 | pythonC1 |
| priority_order | i1/evidence.py:329 | `raw not in self.end and raw not in self.l…` → `True` | i1.test_c.ReviewC.test_N03 | pythonC0 |
| poll_wait | i1/evidence.py:336 | `x.get("wait")==wait` → `True` | i1.test_c.ReviewC.test_N03 | pythonC1 |
| malformed_selection | i1/native_gate.py:82 | `malformed=True` → `continue` | i1.test_c.ReviewC.test_N04 | pythonC0 |
| dead_writer | i1/reductions.py:304 | `if live and a <= start < b:` → `if a <= start < b:` | i1.test_c.ReviewC.test_N05 | pythonC1 |
| pre_arm | i1/reductions.py:59 | `"delayed" if earlier` → `"ignored" if earlier` | i1.test_c.ReviewC.test_N07 | pythonC0 |
| edge_return | i1/reductions.py:119 | `at >= last_event and` → delete | i1.test_c.ReviewC.test_N08 | pythonC1 |
| reverse_size | i1/reductions.py:148 | `integer(length,1,4096)` → `integer(length,1)` | i1.test_c.ReviewC.test_N09 | pythonC0 |
| reverse_late | i1/reductions.py:153 | `<= reverse[0][1]+20000` → delete | i1.test_c.ReviewC.test_N10 | pythonC1 |
| empty_fifo | i1/reductions.py:486 | `complete and str(exc) in {"empty send","e…` → `False` | i1.test_c.ReviewC.test_N11 | pythonC0 |
| terminal_cut | i1/records.py:258 | `"rx_terminal","rx_end",` → delete | i1.test_c.ReviewC.test_N12 | pythonC1 |
| commit_independence | i1/native.py:343 | `obj==len(self.report_reads[c-1])` → `obj==len(self.history[c-1])` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| infra_open | i1/native.py:411 | `if nxt>=limit:` → `if False:` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| peer_tuple | i1/native.py:184 | `x["remote"]==f"127.0.0.1:{expected_port}"` → `True` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| wait_duration | i1/evidence.py:382 | `duration<=integer(data["wait_us"])<=durat…` → `True` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| control_span | i1/evidence.py:551 | `n.gaps.append((tag,"control receive spans…` → `pass` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| stop_status | i1/evidence.py:424 | `require(status in ("ack","pending_D","uno…` → `require(True or status in ("ack","pending…` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| enqueue_order | i1/evidence.py:249 | `require(msg[1] in self.alloc[tag]` → `require(True` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| control_order | i1/evidence.py:253 | `pos<len(prior) and prior[pos]==msg` → `True` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| pending_plausibility | i1/settlement.py:112 | `x["pending"]==rows` → `True` | i1.test_c.ReviewC.test_N18 | pythonC0 |
| unverified_load | i1/reductions.py:347 | `else "offered load, saturation or exposur…` → `else "verified"` | i1.test_c.ReviewC.test_N18 | pythonC1 |
| error_class | i1/evidence.py:149 | `n.faults.append((role,seq,"integrity erro…` → `pass` | i1.test_c.ReviewC.test_N19 | pythonC0 |
| child_abort | i1/evidence.py:145 | `n.gaps.append((role,"aborted child"))` → `pass` | i1.test_c.ReviewC.test_N19 | pythonC1 |
| idle_slip | i1/reductions.py:476 | `idle=series[3]` → `idle=series[2]` | i1.test_c.ReviewC.test_N20 | pythonC0 |
| down_oversize | i1/reductions.py:486 | `"integer outside 1..4096","operation duri…` → `"operation during poll"` | i1.test_c.ReviewC.test_N20 | pythonC1 |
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
| inclusive_D | i1/settlement.py:55 | `x["end"]<=n.end` → `x["end"]<n.end` | i1.test_scope.Accounting.test_crossing | pythonC1 |
| D_crossing | i1/settlement.py:43 | `x.get("start",x["end"])<=n.end` → `x.get("start",x["end"])<n.end` | i1.test_scope.Accounting.test_crossing | pythonC0 |
| abandoned | i1/settlement.py:30 | `self.abandoned[key]=(at,suffix)` → `self.abandoned[key]=(at,0)` | i1.test_scope.Accounting.test_crossing | pythonC1 |
| W_suffix | i1/settlement.py:90 | `rows[idx][0]+=size-self.accepted[k]` → `rows[idx][0]+=size` | i1.test_scope.Accounting.test_crossing | pythonC0 |
| Q_unsent | i1/settlement.py:106 | `row[1]+=u` → `pass` | i1.test_scope.Accounting.test_crossing | pythonC1 |
| Q_retry | i1/settlement.py:107 | `row[2]+=r` → `pass` | i1.test_scope.Accounting.test_crossing | pythonC0 |
| member_count | i1/settlement.py:109 | `rows[self.offers[k][2]][4]+=1` → `pass` | i1.test_scope.Accounting.test_crossing | pythonC1 |
| D_actual | i1/settlement.py:117 | `if actual==self.native.end` → `if x["scheduled"]==self.native.end` | i1.test_scope.Accounting.test_late_inventory | pythonC0 |
| settle_final | i1/settlement.py:155 | `n.faults.append((tag,None,"unsettled appl…` → `pass` | i1.test_scope.Accounting.test_late_inventory | pythonC1 |
| Q_retired | i1/settlement.py:144 | `self.retired.get(stream,n.end+1)<=n.end` → `True` | i1.test_scope.Accounting.test_retirement_boundary | pythonC0 |
| delay_commit | i1/timing.py:98 | `availability_delay_us=difference(commit,s…` → `availability_delay_us=difference(read,sent)` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC1 |
| delay_read | i1/timing.py:99 | `read_delay_us=difference(read,sent)` → `read_delay_us=difference(commit,sent)` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC0 |
| queue_age | i1/timing.py:100 | `queue_us=difference(sent,gen)` → `queue_us=difference(sent,scheduled)` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC1 |
| commit_offset | i1/timing.py:100 | `commit_offset_us=difference(commit,schedu…` → `commit_offset_us=difference(read,scheduled)` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC0 |
| report_overlap | i1/timing.py:86 | `elif read<last[1]:` → `elif False:` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC1 |
| causal_window | i1/timing.py:83 | `read<last[0] or` → delete | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC0 |
| lag_lock | i1/timing.py:45 | `(t,s)<(a,b)` → `t<a` | i1.test_scope.Timing.test_lag | pythonC1 |
| lag_slack | i1/timing.py:44 | `out["slack_us"]=a-t` → `out["slack_us"]=t-a` | i1.test_scope.Timing.test_lag | pythonC0 |
| lag_identity | i1/timing.py:19 | `report["viewer"]==anchor["viewer"]` → `True` | i1.test_scope.Timing.test_lag | pythonC1 |
| lag_unordered | i1/timing.py:32 | `if t==raw:` → `if False:` | i1.test_scope.Timing.test_lag | pythonC0 |
| lag_missing | i1/timing.py:28 | `reason="missing first commit",read_reason` → `reason=None,read_reason` | i1.test_scope.Timing.test_lag | pythonC1 |
| lag_contradiction | i1/timing.py:41 | `s==b or` → delete | i1.test_scope.Timing.test_lag | pythonC0 |
| lag_binding | i1/timing.py:23 | `not source.get("paired",True) or` → delete | i1.test_scope.Timing.test_lag | pythonC1 |
| lag_coverage | i1/timing.py:23 | `not source.get("coverage",True) or` → delete | i1.test_scope.Timing.test_lag | pythonC0 |
| lag_startup | i1/timing.py:18 | `available="N/A"` → `available="unknown"` | i1.test_scope.Timing.test_lag | pythonC1 |
| lag_counts | i1/timing.py:168 | `totals[k][item["available"]]+=1` → `totals[k][item["available"]]+=2` | i1.test_scope.Timing.test_inventory | pythonC0 |
| anchor_event | i1/timing.py:109 | `and obj["event"]==i+1` → delete | i1.test_scope.Timing.test_join_deadline_and_freeze | pythonC1 |
| anchor_offset | i1/timing.py:134 | `anchor_offset_us=difference(at,scheduled)` → `anchor_offset_us=difference(tick,scheduled)` | i1.test_scope.Timing.test_join_deadline_and_freeze | pythonC0 |
| arrival_offset | i1/timing.py:134 | `tick_offset_us=difference(tick,scheduled)` → `tick_offset_us=difference(valid,scheduled)` | i1.test_scope.Timing.test_join_deadline_and_freeze | pythonC1 |
| J_late | i1/timing.py:139 | `late=at>due` → `late=at>=due` | i1.test_scope.Timing.test_join_deadline_and_freeze | pythonC0 |
| activation | i1/timing.py:139 | `activation_us=join.get("activation")` → `activation_us=snap.get("freeze")` | i1.test_scope.Timing.test_join_deadline_and_freeze | pythonC1 |
| first_positive | i1/native.py:285 | `self.stamp(key, "first_app", end, seq)` → `self.stamp(key, "first_app", start, seq)` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC0 |
| no_synthetic_seal | i1/native.py:531 | `if fixture and (role, key[0])` → `if (role, key[0])` | i1.test_scope.Timing.test_no_synthetic_absence | pythonC1 |
| earliest | i1/score.py:39 | `and not (data.observed_first and observed…` → delete | i1.test_scope.Timing.test_no_synthetic_absence | pythonC0 |
| startup_cwnd | i1/timing.py:188 | `cwnd_B=[s["cwnd"]` → `cwnd_B=[s["flight"]` | i1.test_scope.Accounting.test_startup | pythonC1 |
| startup_time | i1/timing.py:192 | `difference(report.get("read"),n.ctx.t0_us…` → `difference(report.get("commit"),n.ctx.t0_…` | i1.test_scope.Accounting.test_startup | pythonC0 |
| live_wait | i1/reductions.py:302 | `if live and waiting and` → `if waiting and` | i1.test_scope.Witness.test_exposure | pythonC1 |
| live_pressure | i1/reductions.py:318 | `if covered=="live"` → `if False` | i1.test_scope.Witness.test_exposure | pythonC0 |
| owner_balance | i1/evidence.py:136 | `x["active"]==x["leases"]==0` → `True` | i1.test_scope.Witness.test_status | pythonC1 |
| cancelled_owner | i1/evidence.py:138 | `and not x.get("cancelled")` → delete | i1.test_scope.Witness.test_status | pythonC0 |
| observer_active | i1/evidence.py:276 | `x["active"]==0 and x["failed"]` → `x["failed"]` | i1.test_scope.Witness.test_status | pythonC1 |
| observer_failure | i1/evidence.py:276 | `and x["failed"] is False` → delete | i1.test_scope.Witness.test_status | pythonC0 |
| control_installed | i1/evidence.py:233 | `and x["installed"]==2147483647` → delete | i1.test_scope.Witness.test_status | pythonC1 |
| short_status | i1/evidence.py:216 | `require(x.get("done") and x["done"][1]!=2` → `require(True` | i1.test_scope.Witness.test_status | pythonC0 |
| cancel_proof | i1/evidence.py:218 | `n.gaps.append((tag,"unproved cancellation…` → `pass` | i1.test_scope.Witness.test_status | pythonC1 |
| no_commit_gap | i1/native_gate.py:49 | `n.gaps.append((ident,"commit membership"))` → `pass` | i1.test_scope.Timing.test_uncertain_commit | pythonC0 |
| commit_options | i1/native_gate.py:107 | `if len(possible)!=1:` → `if False:` | i1.test_scope.Timing.test_uncertain_commit | pythonC1 |
| report_identity | i1/timing.py:76 | `row["key"]==(v+1,66,0,j)` → `True` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC0 |
| sample_once | i1/native.py:245 | `and "sample_ref" not in m` → delete | i1.test_scope.Timing.test_sender_record | pythonC1 |
| sample_time | i1/native.py:246 | `self.objects[key]["schedule_us"]==integer…` → `integer(x["sample"])` | i1.test_scope.Timing.test_sender_record | pythonC0 |
| sample_match | i1/native.py:248 | `m.get("generation",x["generation"])==x["g…` → `True` | i1.test_scope.Timing.test_sender_record | pythonC1 |
| lag_index | i1/timing.py:31 | `read_slack_us"]=raw-t` → `read_slack_us"]=raw+t` | i1.test_scope.Timing.test_complete_table | pythonC0 |
| join_count | i1/timing.py:172 | `sum(r["reason"] is None for r in history)` → `0` | i1.test_scope.Timing.test_complete_table | pythonC1 |
| anchor_count | i1/timing.py:173 | `a["reason"] is None and any` → `False and any` | i1.test_scope.Timing.test_complete_table | pythonC0 |
| amendment_chain | i1/manual.py:147 | `amendment["previous"]==last` → `True` | i1.test_scope.Manual.test_firewall | pythonC1 |
| exhausted | i1/manual.py:40 | `exhausted=len(attempts)>=limit and not re…` → `exhausted=False` | i1.test_scope.Manual.test_retries | pythonC0 |
| launcher_loss | i1/launch.py:249 | `not self.log.first_loss and` → delete | i1.test_scope.Manual.test_release_boundary | pythonC1 |

## I1-LITE

The control, roles2 and python2 batches under `i1_wiring_20261215/lite/` used read-only private overlays, independent writable build directories and the host's loopback. The two Rust suite names are `lite_control` and `lite_role`. Python uses `lite_py`. Each has a clean and restored log named `clean-<suite>.log` and `restore-<suite>.log`. Each edit compiled where applicable and failed its named test. The first roles and python batches are development logs excluded from this count. The JSON retains full edits and failure locations.

The 30-picture input format is used for a one-second functional slot. The recorded regression expects a failed post-D close, positive receipts and unknown negatives. It never launches a media attempt. The two setup tests use individual loopback handshakes and stop before the media barrier. Tests of the proxy and qualification wrapper stub process creation. No shaped service is exercised. The previous six deferrals still apply, together with the stronger release, safety and lifecycle checks deferred by v3.2 §2.

To reproduce this subset, set PYTHON to the pinned interpreter and NEW_PRIVATE_DIRECTORY to a fresh absolute path. The original 292 edits use the historical harness settings, including a separate network namespace. The following selection only runs the LITE groups.

```bash
export I1_LITE_RECORDED=/home/yjlee/Skew_offsync/runs/i1_lite_20261214/18f11588ee6f6e08
"$PYTHON" -I -B i1_check.py lite
mapfile -t ids < <("$PYTHON" -I -B -c 'import json;print(*(x["id"] for x in json.load(open("i1/hooks.json"))["kept"] if x["id"].startswith("lite_")),sep="\n")')
"$PYTHON" -I -B i1/hooks.py "$NEW_PRIVATE_DIRECTORY" "${ids[@]}"
```

S denotes `skew-moq-spike/src/bin/i1_role`. The same purpose statement for each site appears in the machine register.

| ID | Source | Single edit | Failing assertion | Batch |
|---|---|---|---|---|
| lite_control_boundary | T/session/reader.rs:128 | `self.buffer.is_empty() && self.fill().await?.…` → `self.fill().await?.is_none()` | lite_control_boundary | control |
| lite_control_deadline | T/session/reader.rs:129 | `link.now() > link.drain` → `link.now() >= link.drain` | lite_control_boundary | control |
| lite_control_fin | T/session/mod.rs:967 | `else {return Ok(())}` → `else {return Err(SessionError::Internal)}` | lite_control_boundary | control |
| lite_digest | S/main.rs:51 | `format!("{:x}",Sha256::digest(bytes))==pin` → `true` | private_projection | roles2 |
| lite_role | S/main.rs:57 | `p.role==role &&` → delete | private_projection | roles2 |
| lite_projection | S/main.rs:60 | `role.starts_with('v')==masks.is_some() &&` → delete | private_projection | roles2 |
| lite_mask_width | S/main.rs:61 | `v.count_ones()==3` → `true` | private_projection | roles2 |
| lite_proxy_leg | S/main.rs:38 | `self.profile=="step" && self.role=="v0"` → `self.profile=="step"` | proxy_route | roles2 |
| lite_pressure_table | S/main.rs:41 | `(30..120).flat_map` → `(31..120).flat_map` | proxy_route | roles2 |
| lite_alias_join | S/main.rs:89 | `(true,None)=>(1..66)` → `(true,None)=>(3..66)` | upload_setup_only | roles2 |
| lite_reverse_retire | S/main.rs:90 | `(true,Some(_))=>vec![66]` → `(true,Some(_))=>vec![]` | reverse_setup_only | roles2 |
| lite_source_serve | S/main.rs:157 | `self.owner.spawn("source",` → `self.owner.spawn("other",` | upload_setup_only | roles2 |
| lite_viewer_attest | S/main.rs:136 | `self.owner.spawn("viewer",` → `self.owner.spawn("other",` | reverse_setup_only | roles2 |
| lite_persistent_subscribe | S/main.rs:135 | `leases.push(sub.subscribe_open_with_params(wr…` → `drop(sub.subscribe_open_with_params(writer,pa…` | reverse_setup_only | roles2 |
| lite_reverse_publish | S/main.rs:140 | `checked(self.owner.spawn("publish",reports.se…` → `drop(reports);` | reverse_setup_only | roles2 |
| lite_relay_ingress | S/main.rs:122 | `self.owner.upstream(link.clone(),&mut sub,cor…` → `drop(core);` | upload_setup_only | roles2 |
| lite_relay_downstream | S/main.rs:125 | `self.owner.downstream(link.clone(),&mut publi…` → `drop(core);` | reverse_setup_only | roles2 |
| lite_keep_error | S/main.rs:98 | `if first.is_ok()` → `if first.is_err()` | preserve_failure | roles2 |
| lite_media_tick | S/media.rs:34 | `0..3*count` → `0..2*count` | local_catalogue | roles2 |
| lite_media_rotation | S/media.rs:10 | `else{i%16}` → `else{0}` | local_catalogue | roles2 |
| lite_full_catalogue | S/media.rs:11 | `(0..32).filter_map` → `(0..31).filter_map` | local_catalogue | roles2 |
| lite_picture_stamp | S/media.rs:47 | `sink(json!({"kind":"picture_generation","at":…` → delete | local_catalogue | roles2 |
| lite_moving_report | S/media.rs:60 | `t,j,mask,now()` → `t,j,7,now()` | local_reports | roles2 |
| lite_sample_clock | S/media.rs:17 | `sample_us:g(t,j)` → `sample_us:g(t,j)+1` | local_reports | roles2 |
| lite_report_writer | S/media.rs:62 | `group.write(bytes::Bytes::copy_from_slice(&by…` → `let _=bytes;` | local_reports | roles2 |
| lite_wake | S/media.rs:72 | `checked(relay.lock().unwrap().wake())?;` → delete | due_snapshots | roles2 |
| lite_complete_catalogue | T/i1/fanout.rs:240 | `\|\| self.store.len()!=self.table.len()` → delete | late_ingress | roles2 |
| lite_buffer | S/network.rs:2 | `const REQUEST:i32=4_194_304` → `const REQUEST:i32=1_048_576` | upload_setup_only | roles2 |
| lite_wrapper | S/network.rs:33 | `.with_socket_wrapper(move\|_\|wrapper.clone())` → delete | upload_setup_only | roles2 |
| lite_socket_read | S/network.rs:46 | `"read":totals(&x.read)` → `"read":totals(&x.sent)` | socket_export | roles2 |
| lite_socket_unread | S/network.rs:46 | `"unread":totals(&x.unread)` → `"unread":totals(&x.read)` | socket_export | roles2 |
| lite_socket_sent | S/network.rs:46 | `"sent":totals(&x.sent)` → `"sent":totals(&x.unread)` | socket_export | roles2 |
| lite_stopped | S/network.rs:45 | `"stopped":f.stopped` → `"stopped":false` | socket_export | roles2 |
| lite_complete_ticks | T/i1/fanout.rs:240 | `self.ticks.len()!=3*self.count \|\| self.store.…` → `self.store.len()!=self.table.len()` | late_ingress | roles2 |
| lite_bootstrap | S/main.rs:66 | `"read":read,"parsed":parsed` → `"read":parsed,"parsed":read` | boot_clock | roles2 |
| lite_setup_allowance | S/main.rs:72 | `at<=p.t0_us-2_000_000` → `at<=p.t0_us` | boot_clock | roles2 |
| lite_arm_id | S/main.rs:77 | `run==p.run &&` → delete | boot_clock | roles2 |
| lite_arm_time | S/main.rs:77 | `at<p.t0_us` → `at<=p.t0_us` | boot_clock | roles2 |
| lite_arm_stamp | S/main.rs:78 | `"t0":p.t0_us` → `"t0":at` | boot_clock | roles2 |
| lite_drain | S/main.rs:34 | `self.end()+3_000_000` → `self.end()+2_000_000` | boot_clock | roles2 |
| lite_gate_audit | S/media.rs:86 | `checked(core.lock().unwrap().audit())` → `Ok(())` | due_snapshots | roles2 |
| lite_d_fence | S/network.rs:53 | `record(&d,"D",sink);` → delete | socket_barrier | roles2 |
| lite_quiet | S/network.rs:55 | `sink(json!({"kind":"quiescent","at":at}));` → delete | socket_barrier | roles2 |
| lite_final_fence | S/network.rs:62 | `record(&f,"final",sink);` → delete | socket_barrier | roles2 |
| lite_v0_route | i1/lite.py:89 | `p["relay"], p["proxy"], p["v0"]` → `p["relay"], p["proxy"], p["relay"]` | i1.test_lite.Contracts.test_proxy | python2 |
| lite_step_profile | i1/lite.py:89 | `cfg["initial_bps"], cfg["steps"]` → `cfg["initial_bps"], []` | i1.test_lite.Contracts.test_proxy | python2 |
| lite_suite_limit | i1/lite.py:54 | `for i in (1, 2):` → `for i in (1, 2, 3):` | i1.test_lite.Contracts.test_qualification | python2 |
| lite_suite_pin | i1/lite.py:59 | `result["pin"] == expected` → `True` | i1.test_lite.Contracts.test_qualification | python2 |
| lite_suite_complete | i1/lite.py:61 | `result["stages"] ==` → `True or result["stages"] ==` | i1.test_lite.Contracts.test_qualification | python2 |
| lite_shaping_guard | i1/lite.py:211 | `qualification(root, suite_pin())==0` → `True` | i1.test_lite.Contracts.test_qualification_gate | python2 |
| lite_release_retry | i1/lite.py:94 | `if (d/"go").exists():` → `if False:` | i1.test_lite.Contracts.test_closed | python2 |
| lite_setup_only | i1/lite.py:100 | `set(logs["commands"])=={"relay"}` → `True` | i1.test_lite.Contracts.test_early_setup | python2 |
| lite_listener | i1/lite.py:102 | `and not (d/"listen.ready").exists()` → `and True` | i1.test_lite.Contracts.test_early_setup | python2 |
| lite_attempt_limit | i1/lite.py:107 | `len(prior) < 3` → `len(prior) < 4` | i1.test_lite.Contracts.test_attempts | python2 |
| lite_same_pin | i1/lite.py:115 | `old["attempt"] == n and same` → `old["attempt"] == n` | i1.test_lite.Contracts.test_attempts | python2 |
| lite_classification | i1/lite.py:129 | `logs["error"] is None and logs["exits"] and a…` → `True` | i1.test_lite.Contracts.test_closed | python2 |
| lite_allowance | i1/lite.py:138 | `self.deadline = self.t-2_000_000` → `self.deadline = self.t` | i1.test_lite.Contracts.test_barrier | python2 |
| lite_host | i1/lite.py:166 | `list(sample(child.pid))` → `sample(child.pid)` | i1.test_lite.Contracts.test_barrier | python2 |
| lite_barrier | i1/lite.py:178 | `now()<=limit` → `True` | i1.test_lite.Contracts.test_barrier | python2 |
| lite_drain_peers | i1/lite.py:183 | `now()>self.ends["watchdog_us"]-4000000` → `now()>=self.ends["watchdog_us"]-4000000` | i1.test_lite.Contracts.test_barrier | python2 |
| lite_upload_barrier | i1/lite.py:260 | `c.wait(["upload.ready"])` → `pass` | i1.test_lite.Contracts.test_mock_launcher | python2 |
| lite_role_barrier | i1/lite.py:264 | `c.wait([r+".ready" for r in roles])` → `pass` | i1.test_lite.Contracts.test_mock_launcher | python2 |
| lite_role_fd | i1/lite.py:239 | `role,str(fd),digest(prepared.documents[role+"…` → `role,str(fd),digest(prepared.documents["relay…` | i1.test_lite.Contracts.test_mock_launcher | python2 |
| lite_go | i1/lite.py:270 | `os.link(d/"go.staged",d/"go")` → `pass` | i1.test_lite.Contracts.test_mock_launcher | python2 |
| lite_quiet_barrier | i1/lite.py:272 | `c.wait([r+".quiet" for r in roles], c.ends["w…` → `pass` | i1.test_lite.Contracts.test_mock_launcher | python2 |
| lite_drain_marker | i1/lite.py:280 | `(d/"drain").touch(exist_ok=False)` → `pass` | i1.test_lite.Contracts.test_mock_launcher | python2 |
| lite_plan_retry | i1/plan.py:151 | `(series,slot) == ("I1-LITE","functional")` → `slot == "functional"` | i1.test_lite.Contracts.test_functional_budget | python2 |
| lite_scope_pin | i1/pins.py:20 | `PLAN/"I1/I1_SCOPE_v3_2.md": "a00ec654cf7331ab…` → delete | i1.test_lite.Contracts.test_short_schedule | python2 |
| lite_journal_cut | i1/journal.py:147 | `obj.drain = g(count)+3000000` → `obj.drain = D` | i1.test_lite.Contracts.test_short_schedule | python2 |
| lite_score_cut | i1/score.py:202 | `(("O", getattr(journal,"drain",D)-(D-O)), ("D…` → `(("O", O), ("D", D))` | i1.test_lite.Contracts.test_short_schedule | python2 |
| lite_pending_ack | i1/settlement.py:98 | `actual<self.retired[stream]` → `actual<=self.retired[stream]` | i1.test_lite.Contracts.test_range_time | python2 |
| lite_proxy_queue | i1/lite_reduce.py:57 | `e["queue_before"]+(0 if e["dropped"] else e["…` → `e["queue_before"]` | i1.test_lite.Contracts.test_proxy | python2 |
| lite_proxy_service | i1/lite_reduce.py:59 | `e["service_us"]-ctx.t0_us` → `e["received_us"]-ctx.t0_us` | i1.test_lite.Contracts.test_proxy | python2 |
| lite_proxy_drop | i1/lite_reduce.py:58 | `for e in down if e["dropped"]` → `for e in down if not e["dropped"]` | i1.test_lite.Contracts.test_proxy | python2 |
| lite_direct_counts | i1/lite_reduce.py:68 | `require(tx==rx,"carrier residual")` → `require(True,"carrier residual")` | i1.test_lite.Contracts.test_carrier | python2 |
| lite_proxy_counts | i1/lite_reduce.py:71 | `tx==rx+counts["queue_dropped_"+unit]` → `True` | i1.test_lite.Contracts.test_carrier | python2 |
| lite_boot_pin | i1/lite_reduce.py:90 | `x["hash"]==self.master["hashes"][role+".json"]` → `True` | i1.test_lite.Contracts.test_fences | python2 |
| lite_bound_buffers | i1/lite_reduce.py:101 | `x["buffers"]==[8388608]*2` → `True` | i1.test_lite.Contracts.test_fences | python2 |
| lite_readiness | i1/lite_reduce.py:94 | `<=at<=self.n.ctx.t0_us-2000000` → `<=at` | i1.test_lite.Contracts.test_fences | python2 |
| lite_arm_barrier | i1/lite_reduce.py:98 | `self.ready[role]<=at<x["t0"]` → `self.ready[role]<=at<=x["t0"]` | i1.test_lite.Contracts.test_fences | python2 |
| lite_socket_identity | i1/lite_reduce.py:113 | `x["inode"]==arm["inode"]` → `True` | i1.test_lite.Contracts.test_fences | python2 |
| lite_socket_drops | i1/lite_reduce.py:113 | `x["drops"]==arm["drops"]` → `True` | i1.test_lite.Contracts.test_fences | python2 |
| lite_infra_credits | i1/lite_reduce.py:144 | `credit.live.remove(index)` → `pass` | i1.test_lite.Contracts.test_fences | python2 |
| lite_quinn_delta | i1/lite_reduce.py:162 | `if any(delta+undelivered):` → `if False:` | i1.test_lite.Contracts.test_fences | python2 |
| lite_private_truth | i1/lite_reduce.py:40 | `private["masks"]==[m[:len(ledger["pictures"])…` → `True` | i1.test_lite.Recorded.test_archived_plan | python2 |
| lite_ledger | i1/lite_reduce.py:38 | `encode(ledger)==docs["opportunities.json"]` → `True` | i1.test_lite.Recorded.test_archived_plan | python2 |
| lite_failure | i1/lite_reduce.py:183 | `n.gaps.append(("launcher","abnormal exit"))` → `pass` | i1.test_lite.Recorded.test_failure | python2 |
| lite_load | i1/lite_reduce.py:187 | `n.load(d/role,role)` → `if role!="v2":n.load(d/role,role)` | i1.test_lite.Recorded.test_replay | python2 |
| lite_decision_replay | i1/lite_reduce.py:190 | `n.reconcile()` → `pass` | i1.test_lite.Recorded.test_replay | python2 |
| lite_settlement | i1/lite_reduce.py:200 | `settlement=list(e.settlement.watermarks.items…` → `settlement=[]` | i1.test_lite.Recorded.test_failure | python2 |
| lite_scorer | i1/lite_reduce.py:214 | `[reduce_viewer(journal,v) for v in range(3)]` → `[reduce_viewer(journal,0)]*3` | i1.test_lite.Recorded.test_replay | python2 |
| lite_lag_contract | i1/timing.py:157 | `for i in range(count):` → `for i in range(count-1):` | i1.test_lite.Recorded.test_timing | python2 |
| lite_freeze | i1/timing.py:136 | `decision_offset_us=difference(snap.get("freez…` → `decision_offset_us=difference(scheduled,snap.…` | i1.test_lite.Recorded.test_timing | python2 |
| lite_cohorts | i1/lite_reduce.py:207 | `list(summarize(rows,ctx.t0_us,count).items())` → `[]` | i1.test_lite.Recorded.test_replay | python2 |
| lite_startup | i1/lite_reduce.py:218 | `startup(n,v,e.proxy)) for v in range(3)]` → `startup(n,v,e.proxy)) for v in range(2)]` | i1.test_lite.Recorded.test_replay | python2 |
| lite_qualification_stages | i1/lite.py:79 | `suite.stage(name)` → `pass` | i1.test_lite.Contracts.test_suite_wrapper | python2 |
| lite_qualification_outcome | i1/lite.py:82 | `passed=len(stages)==4` → `passed=len(stages)==3` | i1.test_lite.Contracts.test_suite_wrapper | python2 |
| lite_listener_barrier | i1/lite.py:251 | `c.wait(["listen.ready"])` → `pass` | i1.test_lite.Contracts.test_mock_launcher | python2 |
| lite_release_guard | i1/lite.py:269 | `now()<=c.deadline and not log.first_loss` → `now()>c.deadline and not log.first_loss` | i1.test_lite.Contracts.test_mock_launcher | python2 |
| lite_tls_fd | i1/lite.py:241 | `(fd,) if tls<0 else (fd,tls)` → `(fd,)` | i1.test_lite.Contracts.test_mock_launcher | python2 |
| lite_proxy_spawn | i1/lite.py:256 | `c.spawn("proxy",command)` → `pass` | i1.test_lite.Contracts.test_proxy_bootstrap | python2 |
| lite_proxy_ready | i1/lite.py:257 | `c.wait(["link.ready"])` → `pass` | i1.test_lite.Contracts.test_proxy_bootstrap | python2 |
| lite_proxy_schedule | i1/lite.py:255 | `immutable(d/"schedule.json",spec["steps"])` → `pass` | i1.test_lite.Contracts.test_proxy_bootstrap | python2 |
| lite_proxy_drain | i1/lite.py:275 | `os.kill(child.pid,15)` → `pass` | i1.test_lite.Contracts.test_proxy_bootstrap | python2 |
| lite_socket_quiescence | i1/lite_reduce.py:133 | `<=max(self.quiet.values())<=final["at"]` → `<=max(self.quiet.values())` | i1.test_lite.Contracts.test_fences | python2 |
| lite_socket_sequence | i1/lite_reduce.py:136 | `self.socket[tag] = final` → `self.socket[tag] = d` | i1.test_lite.Contracts.test_fences | python2 |
| lite_object_cut | i1/score.py:188 | `("O", getattr(journal,"drain",D)-(D-O)-k.pts)` → `("O", O-k.pts)` | i1.test_lite.Contracts.test_short_schedule | python2 |
| lite_infra_witness | i1/lite_reduce.py:143 | `n.branches.get((tag,stream))==("infra",direct…` → `True` | i1.test_lite.Contracts.test_fences | python2 |
