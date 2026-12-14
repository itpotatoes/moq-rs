# I1 hook register v3.2 R1

Phase C recorded 130 Rust and 160 Python single edits. Step 7 preparation adds two native recorder edits, bringing that generation to 292. Each failed its named test in its recorded batch. Six families of decisions or proofs remain deferred. One edit keeps P06 as a historical compatibility test.

The original 292 edits and the first 108 LITE edits form the 400-site baseline. R1 adds 111 IDs. Of the resulting 511 sites, 223 were exercised offline for this revision, including four earlier entries moved to the LITE suites. The remaining 288 retain historical results only. Source locations follow the current tree.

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
| successful_open | T/session/wiring/output.rs:220 | `self.opened(alias,u64::from(s.id()),id_gr…` → delete | live_dual_role_and_ranges | rustC0 |
| live_range | Q/streams/state.rs:179 | `stream.pending.i1_range(lo, hi)` → `(0,0)` | live_dual_role_and_ranges | rustC1 |
| raw_accept | T/session/wiring.rs:444 | `self.event(json!({"kind":"raw_accept","st…` → delete | live_dual_role_and_ranges | rustC2 |
| raw_prefix | T/session/wiring.rs:412 | `self.event(json!({"kind":"prefix_read","stream":id}));` → delete | lite_full_prefix | rs5 |
| direct_read | T/session/reader.rs:238 | `if self.trace.is_some() && self.buffer.is…` → `if false` | review_short_clean_report_stream | rustC0 |
| limit_evidence | T/session/request_id.rs:84 | `"peer_limit":send.peer_max` → `"peer":send.peer_max` | review_short_clean_report_stream | rustC1 |
| duplicate_before_allocation | T/session/subscriber.rs:440 | `if ids.link().is_some() && self.subscribe…` → `if false && self.subscriber_names` | live_dual_role_and_ranges | rustC2 |
| origin | T/session/wiring.rs:262 | `!Arc::ptr_eq(track,&r.track)` → `false` | actual_origin_and_held_validation | rustC3 |
| reader_join | T/session/subscriber.rs:909 | `if !r.validated &#124;&#124;` → `if false &&` | actual_origin_and_held_validation | rustC0 |
| suffix | T/session/wiring.rs:352 | `if count!=n &&` → `if false &&` | review_short_clean_report_stream | rustC1 |
| child_result | T/i1/fanout.rs:417 | `if failed{return Err("child failure");}` → delete | owner_failure_abort_and_join_budget | rustC2 |
| declared_size | T/session/wiring.rs:128 | `if self.catalogue.get().and_then(&#124;t&…` → `if false` | declared_size_before_allocation | rustC3 |
| gate_cursor | T/i1/gate.rs:439 | `self.crossing=Some((key,cursor));` → delete | review_d_crossing_and_drop | rustC0 |
| drop_release | T/session/wiring/output.rs:33 | `g.cancel(key,now)?;` → delete | review_d_crossing_and_drop | rustC1 |
| sample_clock | Q/stats.rs:226 | `SAMPLE_CLOCK.with(&#124;c&#124; c.get().m…` → `None` | live_dual_role_and_ranges | rustC2 |
| queue_accounting | T/session/wiring/meter.rs:108 | `p[0]+=writer;` → delete | live_dual_role_and_ranges | rustC3 |
| observer_correlation | T/session/wiring/output.rs:71 | `raw::ConnectionStats::i1_poll(poll,` → `raw::ConnectionStats::i1_poll(0,` | live_dual_role_and_ranges | rustC0 |
| failure_seal | T/i1/record.rs:183 | `if bytes.len()<=RESERVE` → `if false` | reserved_seal_on_consumer_failure | rustC1 |
| pack_snapshot | T/i1/record.rs:61 | `self.slots.back().map_or(0,&#124;s&#124;(WIDTH-s.len).min(raw.le…` → `0usize` | stalled_snapshot_and_sticky_queue_loss | rs5 |
| overflow_evidence | T/i1/record.rs:63 | `self.loss=Some(json!([self.n,at,role,"queue"]));` → delete | stalled_snapshot_and_sticky_queue_loss | rs5 |
| drain_commit | T/session/wiring.rs:355 | `self.drained(66)?;` → delete | live_dual_role_and_ranges | rustC2 |
| terminal_evidence | T/session/wiring.rs:423 | `guard.2=true;` → `guard.2=false;` | live_dual_role_and_ranges | rustC3 |
| fence_count | T/session/wiring.rs:253 | `let count=all.get(&alias).map_or(0,&#124;…` → `let count=0;` | live_dual_role_and_ranges | rustC0 |
| handoff | T/session/wiring/output.rs:248 | `"kind":"handoff"` → `"kind":"missing_handoff"` | live_dual_role_and_ranges | rustC1 |
| priority | T/session/wiring/output.rs:232 | `"kind":"priority"` → `"kind":"missing_priority"` | live_dual_role_and_ranges | rustC2 |
| stop | T/session/wiring/output.rs:171 | `"kind":"stopped"` → `"kind":"missing_stop"` | live_dual_role_and_ranges | rustC3 |
| locked_revocation | T/session/wiring/interlock.rs:21 | `lock.lock()?;` → delete | locked_revocation | rustC0 |
| generator | T/session/wiring/meter.rs:132 | `"kind":"generator"` → `"kind":"no_generator"` | live_dual_role_and_ranges | rustC1 |
| gate_input | T/i1/fanout.rs:95 | `if valid{"gate_input"}` → `if valid{"omitted"}` | namespace_leases_partial_latches_and_sparse_resume | rustC2 |
| disconnect | T/i1/fanout.rs:141 | `"kind":"disconnect"` → `"kind":"omitted"` | namespace_leases_partial_latches_and_sparse_resume | rustC3 |
| receiver_inventory | T/session/wiring.rs:288 | `"kind":"receiver_inventory"` → `"kind":"omitted"` | namespace_leases_partial_latches_and_sparse_resume | rustC0 |
| attested | T/i1/fanout.rs:327 | `link.attested();` → delete | namespace_leases_partial_latches_and_sparse_resume | rustC1 |
| suffix_ledger | T/session/wiring.rs:342 | `"kind":"report_suffix"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC2 |
| peer_stop | N/i1_socket.rs:161 | `let stopped=s.peer_cut.contains(&t.destin…` → `let stopped=false;` | peer_cut_and_unread | rustC3 |
| send_error | N/i1_socket.rs:168 | `result } fn poll_recv` → `Ok(()) } fn poll_recv` | peer_cut_and_unread | rustC0 |
| unread | N/i1_socket.rs:123 | `s.receive(&meta,true)` → `s.receive(&meta,false)` | peer_cut_and_unread | rustC1 |
| fin_serialization | T/session/wiring/output.rs:151 | `let _meter=self.link.meter.lock().unwrap();` → delete | live_dual_role_and_ranges | rustC2 |
| gate_poll | T/session/wiring/output.rs:113 | `"kind":"gate_poll"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC3 |
| writer_summary | T/session/wiring/output.rs:56 | `"kind":"poll_totals"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC0 |
| writer_interval | T/session/wiring/meter.rs:231 | `"kind":"writer_interval"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC1 |
| control_offer | T/session/writer.rs:50 | `"kind":"control_offer"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC2 |
| control_progress | T/session/writer.rs:59 | `"kind":"control_progress"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC3 |
| ingress_reservation | T/session/wiring.rs:132 | `"kind":"declared"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC0 |
| lease_return | T/i1/fanout.rs:386 | `namespace_link.revoke("namespace closed");` → delete | namespace_leases_partial_latches_and_sparse_resume | rustC1 |
| clone | T/i1/fanout.rs:233 | `"kind":"clone_state"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC2 |
| charge | T/i1/fanout.rs:236 | `"kind":"charge"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC3 |
| gate_attach | T/i1/fanout.rs:130 | `link.attach_gate(c.owner.clone()).map_err…` → delete | visual_gate_to_native_output | rustC0 |
| attestation | T/i1/fanout.rs:323 | `"kind":"attestation"` → `"kind":"omitted"` | visual_gate_to_native_output | rustC1 |
| media_bound | T/session/wiring/meter.rs:63 | `if self.media_bytes+n>96*1024*1024` → `if false` | aggregate_logical_budget | rustC2 |
| opt_in | T/session/request_id.rs:109 | `if !self.observing(){return Ok(None);}` → delete | competing_producers_and_budget | rustC3 |
| accept_failure | T/session/wiring.rs:439 | `self.revoke("accept failed");` → delete | live_dual_role_and_ranges | rustC0 |
| io_abort | T/session/wiring.rs:463 | `if !self.2{self.0.event` → `if false{self.0.event` | live_dual_role_and_ranges | rustC1 |
| wake_registration | T/session/wiring/output.rs:110 | `gate.wait_writer(key,&w);` → delete | disconnect_wakes_pending_writer | rustC2 |
| wake_release | T/i1/gate.rs:269 | `w.wake();` → delete | disconnect_wakes_pending_writer | rustC3 |
| pressure_commit | T/session/wiring.rs:332 | `}else if n==120{` → `}else if false{` | pressure_commit_without_selector | rustC0 |
| fin | T/session/wiring/output.rs:155 | `"kind":"fin"` → `"kind":"missing_fin"` | live_dual_role_and_ranges | rustC1 |
| raw_magic | T/session/wiring.rs:410 | `if bytes.as_ref()!=[b]` → `if false` | round_two_prefix_and_cancel | rustC2 |
| incoming_route | T/session/mod.rs:971 | `l.check(&msg,true).inspect_err(&#124;_&#1…` → delete | incoming_route_and_completion | rustC3 |
| egress_route | T/session/request_id.rs:128 | `l.check(&msg,false).inspect_err(&#124;_&#…` → delete | endpoint_guards | rustC0 |
| fence_guard | T/session/wiring.rs:244 | `self.finished.lock().unwrap().contains(&a…` → `false` | endpoint_guards | rustC1 |
| peer_identity | T/session/wiring.rs:179 | `native.remote_address()!=self.peer` → `false` | round_two_peer | rustC2 |
| namespace_setup | T/session/mod.rs:846 | `wiring::setup("encoded","server",our_max_…` → `let _=our_max_request_id;` | live_namespace_and_encode_failure | rustC3 |
| terminal_reset | T/session/wiring/output.rs:42 | `s.reset(raw::VarInt::from_u32(0x10c)).is_…` → `true` | interrupted_native_stream | rustC0 |
| control_priority_client | T/session/mod.rs:655 | `control_send.set_priority(CONTROL_STREAM_…` → `let _=&control_send;` | live_namespace_and_encode_failure | rustC1 |
| data_priority_set | T/session/wiring/output.rs:230 | `stream.set_priority(installed).map_err(&#…` → delete | live_dual_role_and_ranges | rustC2 |
| handoff_readback | T/session/wiring/output.rs:142 | `out.stream.as_ref().unwrap().priority().m…` → `installed` | interrupted_native_stream | rustC3 |
| io_error | T/session/wiring.rs:468 | `if let Err(e)=res{error.get_or_insert(e);}` → `let _=res;` | endpoint_guards | rustC0 |
| queue_cancel | T/session/wiring/output.rs:43 | `meter.abandon(key,Some(s.id().into()),res…` → delete | interrupted_native_stream | rustC1 |
| completion_guard | T/session/subscriber.rs:912 | `if link.completion.lock().unwrap().keys()…` → `if false` | incoming_route_and_completion | rustC2 |
| control_priority_server | T/session/mod.rs:776 | `control_send.set_priority(CONTROL_STREAM_…` → `let _=&control_send;` | live_namespace_and_encode_failure | rustC3 |
| wt_path | T/session/wiring.rs:167 | `path=="/"` → `true` | endpoint_guards | rustC0 |
| wt_query | T/session/wiring.rs:167 | `query.is_none()` → `true` | endpoint_guards | rustC1 |
| wt_protocol | T/session/wiring.rs:167 | `protocol==Some("moqt-16")` → `true` | endpoint_guards | rustC2 |
| controller | T/session/wiring.rs:167 | `cc==if self.relay {"cubic"} else {"bbr"}` → `true` | endpoint_guards | rustC3 |
| raw_cap | T/session/wiring.rs:389 | `count<16384` → `true` | endpoint_guards | rustC0 |
| raw_duplicate | T/session/wiring.rs:389 | `self.active.lock().unwrap().insert(id)` → `true` | endpoint_guards | rustC1 |
| connection_event | T/session/wiring.rs:175 | `"kind":"connection"` → `"kind":"omitted"` | live_namespace_and_encode_failure | rustC2 |
| limits_event | T/session/request_id.rs:84 | `"kind":"limits"` → `"kind":"omitted"` | live_namespace_and_encode_failure | rustC3 |
| control_priority_event | T/session/wiring.rs:111 | `"kind":"control_priority"` → `"kind":"omitted"` | live_namespace_and_encode_failure | rustC0 |
| lookup_event | T/session/wiring.rs:265 | `"kind":"lookup"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC1 |
| report_event | T/session/wiring.rs:337 | `"kind":"report"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC2 |
| io_stopped_event | T/session/wiring.rs:532 | `"kind":"io_stopped"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC3 |
| poll_event | T/session/wiring/output.rs:95 | `"kind":"poll"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC0 |
| cancel_handle | T/session/subscribe.rs:294 | `r.life.cancelled=true;` → delete | handle_drop_fence_and_done_audit | rustC1 |
| producer_close | T/session/subscriber.rs:891 | `r.life.close(fence)?;` → delete | handle_drop_fence_and_done_audit | rustC2 |
| done_count | T/session/wiring.rs:60 | `if count<self.ids.len() as u64` → `if false` | invalid_report_route_wire_delta_and_alias | rustC3 |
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
| fin_action | T/session/wiring/output.rs:147 | `let finished=stream.finish().is_ok();` → `let finished=true;` | interrupted_native_stream | rustC0 |
| lag_guard | T/i1.rs:132 | `i.saturating_sub(2)` → `i.saturating_sub(1)` | lag_is_offline_only | rustC1 |
| commit_cutoff | T/i1.rs:133 | `c.commit_us <= cutoff` → `c.commit_us < cutoff` | lag_is_offline_only | rustC2 |
| candidate | T/i1.rs:134 | `eligible.last()` → `eligible.first()` | lag_is_offline_only | rustC3 |
| observer_join | T/session/wiring/output.rs:184 | `"kind":"observer_join"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC0 |
| observer_drain | T/session/wiring.rs:530 | `if let Err(e)=l.join_observers().await{er…` → delete | live_dual_role_and_ranges | rustC1 |
| positive_range | T/session/wiring/meter.rs:223 | `"kind":"pending_range"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC2 |
| owner_abort | T/i1/fanout.rs:418 | `&#124;&#124;cancelled&#124;&#124;` → `&#124;&#124;` | cancelled_owner_cannot_clear | rustC3 |
| read_control | T/session/wiring.rs:110 | `let installed=raw::ConnectionStats::i1_ta…` → `let installed=None;` | live_namespace_and_encode_failure | rustC0 |
| check_grants | T/session/wiring/meter.rs:237 | `grants[..4]!=[16384;4]` → `false` | installed_grant_in_each_direction | rustC1 |
| check_overflow | T/session/wiring/meter.rs:237 | `&#124;&#124; lost>0` → delete | installed_grant_in_each_direction | rustC2 |
| report_sample | T/session/wiring/meter.rs:123 | `"kind":"report_sample"` → `"kind":"omitted"` | live_dual_role_and_ranges | rustC3 |
| live_writer | T/session/wiring/output.rs:97 | `"live":live` → `"live":false` | live_dual_role_and_ranges | rustC0 |
| flow_denial | Q/streams/mod.rs:269 | `self.state.i1.deny(cause, self.id.into());` → delete | grants_release_and_reset | rustC1 |
| flow_connection | Q/streams/mod.rs:266 | `self.state.max_data <= self.state.data_sent` → `false` | grants_release_and_reset | rustC2 |
| flow_stream | Q/streams/mod.rs:267 | `stream.max_data <= stream.pending.offset()` → `false` | grants_release_and_reset | rustC3 |
| flow_local | Q/streams/mod.rs:268 | `self.state.send_window <= self.state.unac…` → `false` | grants_release_and_reset | rustC0 |
| priority_actual | Q/streams/mod.rs:369 | `i1_installed(stream.priority)` → `i1_installed(0)` | live_namespace_and_encode_failure | rustC1 |
| priority_install | Q/streams/mod.rs:368 | `stream.priority = priority;` → delete | live_namespace_and_encode_failure | rustC2 |
| payload_meter | T/session/wiring/meter.rs:80 | `job.accepted+=n;` → delete | live_dual_role_and_ranges | rustC3 |
| typed_raw | T/session/wiring.rs:371 | `=>"integrity"` → `=>"unresolved"` | round_two_prefix_and_cancel | rustC0 |
| next_stream | Q/streams/mod.rs:50 | `self.state.i1.record(tag, dir as u64, nex…` → delete | grants_release_and_reset | rustC1 |
| read_credit | i1/checker.py:124 | `data["read"] <= drain and first` → `at <= drain and first` | i1.test_fix.Review.test_P01 | pythonC0 |
| raw_bijection | i1/evidence.py:524 | `elif sender!=sid:` → `elif False:` | i1.test_fix.Review.test_P02 | pythonC1 |
| sender_join | i1/evidence.py:522 | `if sender is None:` → `if False:` | i1.test_fix.Review.test_P02 | pythonC0 |
| accepted_prefix | i1/evidence.py:555 | `m.get("accepted",0)<n.objects[key]["app_B"]` → `False` | i1.test_fix.Review.test_P02 | pythonC1 |
| fin_result | i1/evidence.py:442 | `x["ok"] is True,"failed FIN"` → `True,"failed FIN"` | i1.test_fix.Review.test_P02 | pythonC0 |
| encode_failure | i1/evidence.py:268 | `require(x["encodable"] is True and stage in` → `require(True or stage in` | i1.test_fix.Review.test_P02 | pythonC1 |
| peer_limit | i1/evidence.py:261 | `x.get("peer_limit")==100` → `True` | i1.test_fix.Review.test_P02 | pythonC0 |
| opener_fence | i1/evidence.py:321 | `require(k not in self.fences and x["count"]` → `require(True or x["count"]` | i1.test_fix.Review.test_P02 | pythonC1 |
| class_priority | i1/evidence.py:355 | `x["wire"]==int(1<alias<66)` → `True` | i1.test_fix.Review.test_P02 | pythonC0 |
| io_balance | i1/evidence.py:304 | `not any(t==tag for t,_ in n.live_tasks)` → `True` | i1.test_fix.Review.test_P02 | pythonC1 |
| lease_balance | i1/evidence.py:502 | `for role in sorted({role for role,_ in self.tasks&#124;self…` → `for role in ():` | i1.test_lite_fix.Replay.test_socket | py3 |
| retire_before_lookup | i1/evidence.py:352 | `and not self.stages.get((tag,key[1]))` → delete | i1.test_fix.Review.test_P02 | pythonC1 |
| open_stage | i1/native.py:410 | `(tag,poll) in self.evidence.open_polls and` → delete | i1.test_fix.Review.test_P02 | pythonC0 |
| report_order | i1/native.py:346 | `require(record["sample_us"]` → `require(True or record["sample_us"]` | i1.test_fix.Review.test_P02 | pythonC1 |
| generation | i1/evidence.py:710 | `if must and key not in self.generated:` → `if False:` | i1.test_fix.Review.test_P03 | pythonC0 |
| sampling | i1/evidence.py:715 | `if not set(range(n.ctx.t0_us,n.end,10000))` → `if False and not set(range(n.ctx.t0_us,n.…` | i1.test_fix.Review.test_P03 | pythonC1 |
| socket_inventory | i1/evidence.py:632 | `if tag not in self.socket:` → `if False:` | i1.test_fix.Review.test_P03 | pythonC0 |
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
| uni_boundary | i1/evidence.py:688 | `or self.io_cut.get(tag,0)<self.n.end` → delete | i1.test_c.ReviewC.test_N02 | pythonC0 |
| orphan_rx | i1/evidence.py:688 | `tag in self.bad_rx or` → delete | i1.test_c.ReviewC.test_N02 | pythonC1 |
| live_label | i1/native.py:496 | `out[label] = "not_observed_by_cutoff"` → `out[label] = "absent"` | i1.test_c.ReviewC.test_N02 | pythonC0 |
| sender_time | i1/evidence.py:551 | `if m["read"]<start:` → `if False:` | i1.test_c.ReviewC.test_N03 | pythonC1 |
| priority_order | i1/evidence.py:356 | `raw not in self.end and raw not in self.l…` → `True` | i1.test_c.ReviewC.test_N03 | pythonC0 |
| poll_wait | i1/evidence.py:363 | `x.get("wait")==wait` → `True` | i1.test_c.ReviewC.test_N03 | pythonC1 |
| malformed_selection | i1/native_gate.py:82 | `malformed=True` → `continue` | i1.test_c.ReviewC.test_N04 | pythonC0 |
| dead_writer | i1/reductions.py:304 | `if live and a <= start < b:` → `if a <= start < b:` | i1.test_c.ReviewC.test_N05 | pythonC1 |
| pre_arm | i1/reductions.py:59 | `"delayed" if earlier` → `"ignored" if earlier` | i1.test_c.ReviewC.test_N07 | pythonC0 |
| edge_return | i1/reductions.py:119 | `at >= last_event and` → delete | i1.test_c.ReviewC.test_N08 | pythonC1 |
| reverse_size | i1/reductions.py:148 | `integer(length,1,4096)` → `integer(length,1)` | i1.test_c.ReviewC.test_N09 | pythonC0 |
| reverse_late | i1/reductions.py:153 | `<= reverse[0][1]+20000` → delete | i1.test_c.ReviewC.test_N10 | pythonC1 |
| empty_fifo | i1/reductions.py:486 | `complete and str(exc) in {"empty send","e…` → `False` | i1.test_c.ReviewC.test_N11 | pythonC0 |
| terminal_cut | i1/records.py:258 | `"rx_terminal","rx_end",` → delete | i1.test_c.ReviewC.test_N12 | pythonC1 |
| commit_independence | i1/native.py:347 | `obj==len(self.report_reads[c-1])` → `obj==len(self.history[c-1])` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| infra_open | i1/native.py:415 | `if nxt>=limit:` → `if False:` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| peer_tuple | i1/native.py:188 | `x["remote"]==f"127.0.0.1:{expected_port}"` → `True` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| wait_duration | i1/evidence.py:409 | `duration<=integer(data["wait_us"])<=durat…` → `True` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| control_span | i1/evidence.py:601 | `n.gaps.append((tag,"control receive spans…` → `pass` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| stop_status | i1/evidence.py:451 | `require(status in ("ack","pending_D","uno…` → `require(True or status in ("ack","pending…` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| enqueue_order | i1/evidence.py:271 | `require(msg[1] in self.alloc[tag]` → `require(True` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| control_order | i1/evidence.py:275 | `pos<len(prior) and prior[pos]==msg` → `True` | i1.test_c.ReviewC.test_N13 | pythonC2 |
| pending_plausibility | i1/settlement.py:138 | `x["pending"]==rows` → `True` | i1.test_c.ReviewC.test_N18 | pythonC0 |
| unverified_load | i1/reductions.py:347 | `else "offered load, saturation or exposur…` → `else "verified"` | i1.test_c.ReviewC.test_N18 | pythonC1 |
| error_class | i1/evidence.py:164 | `n.faults.append((role,seq,"integrity erro…` → `pass` | i1.test_c.ReviewC.test_N19 | pythonC0 |
| child_abort | i1/evidence.py:160 | `n.gaps.append((role,"aborted child"))` → `pass` | i1.test_c.ReviewC.test_N19 | pythonC1 |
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
| inclusive_D | i1/settlement.py:79 | `x["end"]<=n.end` → `x["end"]<n.end` | i1.test_scope.Accounting.test_crossing | pythonC1 |
| D_crossing | i1/settlement.py:67 | `x.get("start",x["end"])<=n.end` → `x.get("start",x["end"])<n.end` | i1.test_scope.Accounting.test_crossing | pythonC0 |
| abandoned | i1/settlement.py:54 | `self.abandoned[key]=(at,suffix)` → `self.abandoned[key]=(at,0)` | i1.test_scope.Accounting.test_crossing | pythonC1 |
| W_suffix | i1/settlement.py:116 | `rows[idx][0]+=size-self.accepted[k]` → `rows[idx][0]+=size` | i1.test_scope.Accounting.test_crossing | pythonC0 |
| Q_unsent | i1/settlement.py:132 | `row[1]+=u` → `pass` | i1.test_scope.Accounting.test_crossing | pythonC1 |
| Q_retry | i1/settlement.py:133 | `row[2]+=r` → `pass` | i1.test_scope.Accounting.test_crossing | pythonC0 |
| member_count | i1/settlement.py:135 | `rows[self.offers[k][2]][4]+=1` → `pass` | i1.test_scope.Accounting.test_crossing | pythonC1 |
| D_actual | i1/settlement.py:145 | `if actual==self.native.end` → `if x["scheduled"]==self.native.end` | i1.test_scope.Accounting.test_late_inventory | pythonC0 |
| settle_final | i1/settlement.py:185 | `n.faults.append((tag,None,"unsettled appl…` → `pass` | i1.test_scope.Accounting.test_late_inventory | pythonC1 |
| Q_retired | i1/settlement.py:174 | `self.retired.get(stream,n.end+1)<=n.end` → `True` | i1.test_scope.Accounting.test_retirement_boundary | pythonC0 |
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
| first_positive | i1/native.py:289 | `self.stamp(key, "first_app", end, seq)` → `self.stamp(key, "first_app", start, seq)` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC0 |
| no_synthetic_seal | i1/native.py:535 | `if fixture and (role, key[0])` → `if (role, key[0])` | i1.test_scope.Timing.test_no_synthetic_absence | pythonC1 |
| earliest | i1/score.py:39 | `and not (data.observed_first and observed…` → delete | i1.test_scope.Timing.test_no_synthetic_absence | pythonC0 |
| startup_cwnd | i1/timing.py:188 | `cwnd_B=[s["cwnd"]` → `cwnd_B=[s["flight"]` | i1.test_scope.Accounting.test_startup | pythonC1 |
| startup_time | i1/timing.py:192 | `difference(report.get("read"),n.ctx.t0_us…` → `difference(report.get("commit"),n.ctx.t0_…` | i1.test_scope.Accounting.test_startup | pythonC0 |
| live_wait | i1/reductions.py:302 | `if live and waiting and` → `if waiting and` | i1.test_scope.Witness.test_exposure | pythonC1 |
| live_pressure | i1/reductions.py:318 | `if covered=="live"` → `if False` | i1.test_scope.Witness.test_exposure | pythonC0 |
| owner_balance | i1/evidence.py:151 | `x["active"]==x["leases"]==0` → `True` | i1.test_scope.Witness.test_status | pythonC1 |
| cancelled_owner | i1/evidence.py:153 | `and not x.get("cancelled")` → delete | i1.test_scope.Witness.test_status | pythonC0 |
| observer_active | i1/evidence.py:299 | `x["active"]==0 and x["failed"]` → `x["failed"]` | i1.test_scope.Witness.test_status | pythonC1 |
| observer_failure | i1/evidence.py:299 | `and x["failed"] is False` → delete | i1.test_scope.Witness.test_status | pythonC0 |
| control_installed | i1/evidence.py:255 | `and x["installed"]==2147483647` → delete | i1.test_scope.Witness.test_status | pythonC1 |
| short_status | i1/evidence.py:231 | `require(x.get("done") and x["done"][1]!=2` → `require(True` | i1.test_scope.Witness.test_status | pythonC0 |
| cancel_proof | i1/evidence.py:233 | `n.gaps.append((tag,"unproved cancellation…` → `pass` | i1.test_scope.Witness.test_status | pythonC1 |
| no_commit_gap | i1/native_gate.py:49 | `n.gaps.append((ident,"commit membership"))` → `pass` | i1.test_scope.Timing.test_uncertain_commit | pythonC0 |
| commit_options | i1/native_gate.py:107 | `if len(possible)!=1:` → `if False:` | i1.test_scope.Timing.test_uncertain_commit | pythonC1 |
| report_identity | i1/timing.py:76 | `row["key"]==(v+1,66,0,j)` → `True` | i1.test_scope.Timing.test_delayed_fifo_partial | pythonC0 |
| sample_once | i1/native.py:249 | `and "sample_ref" not in m` → delete | i1.test_scope.Timing.test_sender_record | pythonC1 |
| sample_time | i1/native.py:250 | `self.objects[key]["schedule_us"]==integer…` → `integer(x["sample"])` | i1.test_scope.Timing.test_sender_record | pythonC0 |
| sample_match | i1/native.py:252 | `m.get("generation",x["generation"])==x["g…` → `True` | i1.test_scope.Timing.test_sender_record | pythonC1 |
| lag_index | i1/timing.py:31 | `read_slack_us"]=raw-t` → `read_slack_us"]=raw+t` | i1.test_scope.Timing.test_complete_table | pythonC0 |
| join_count | i1/timing.py:172 | `sum(r["reason"] is None for r in history)` → `0` | i1.test_scope.Timing.test_complete_table | pythonC1 |
| anchor_count | i1/timing.py:173 | `a["reason"] is None and any` → `False and any` | i1.test_scope.Timing.test_complete_table | pythonC0 |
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
| lite_control_boundary | T/session/reader.rs:141 | `if self.buffer.is_empty() { let (result,read_at)` → `if true { let (result,read_at)` | lite_control_boundary | rs5 |
| lite_control_deadline | T/session/reader.rs:144 | `read_at <= link.drain` → `read_at < link.drain` | lite_control_boundary | rs5 |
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
| lite_media_tick | S/media.rs:48 | `0..3*count` → `0..2*count` | local_catalogue | rs7 |
| lite_media_rotation | S/media.rs:10 | `else{i%16}` → `else{0}` | local_catalogue | rs7 |
| lite_full_catalogue | S/media.rs:11 | `(0..32).filter_map` → `(0..31).filter_map` | local_catalogue | rs7 |
| lite_picture_stamp | S/media.rs:62 | `sink(json!({"kind":"picture_generation","at":stamp,"in…` → delete | local_catalogue | rs7 |
| lite_moving_report | S/media.rs:81 | `t,j,mask,now()` → `t,j,7,now()` | local_reports | rs7 |
| lite_sample_clock | S/media.rs:17 | `sample_us:g(t,j)` → `sample_us:g(t,j)+1` | local_reports | rs7 |
| lite_report_writer | S/media.rs:83 | `group.write(bytes::Bytes::copy_from_slice(&bytes))?;` → `let _=bytes;` | local_reports | rs7 |
| lite_wake | S/media.rs:100 | `checked(relay.lock().unwrap().wake())?;` → delete | due_snapshots | rs7 |
| lite_complete_catalogue | T/i1/fanout.rs:247 | `&#124;&#124; self.store.len()!=self.table.len()` → delete | late_ingress | rs7 |
| lite_buffer | T/session/reader.rs:110 | `"buffered":self.buffer.len()` → `"buffered":1` | lite_control_read_return | rs5 |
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
| lite_gate_audit | S/media.rs:114 | `checked(core.lock().unwrap().audit())` → `Ok(())` | due_snapshots | rs7 |
| lite_d_fence | S/network.rs:53 | `record(&d,"D",sink);` → delete | socket_barrier | rs7 |
| lite_quiet | S/network.rs:55 | `sink(json!({"kind":"quiescent","at":at}));` → delete | socket_barrier | rs7 |
| lite_final_fence | S/network.rs:62 | `record(&f,"final",sink);` → delete | socket_barrier | rs7 |
| lite_v0_route | i1/lite.py:98 | `p["relay"], p["proxy"], p["v0"]` → `p["relay"], p["proxy"], p["relay"]` | i1.test_lite.Contracts.test_proxy | py3 |
| lite_step_profile | i1/lite.py:98 | `cfg["initial_bps"], cfg["steps"]` → `cfg["initial_bps"], []` | i1.test_lite.Contracts.test_proxy | py3 |
| lite_suite_limit | i1/lite.py:57 | `for i in (1, 2):` → `for i in (1, 2, 3):` | i1.test_lite.Contracts.test_qualification | py3 |
| lite_suite_pin | i1/lite.py:62 | `result["pin"] == expected` → `True` | i1.test_lite_fix.Entry.test_qualification_artifacts | py3 |
| lite_suite_complete | i1/lite.py:64 | `and "artifacts" in result` → delete | i1.test_lite_fix.Entry.test_suite_identity | py3 |
| lite_shaping_guard | i1/lite.py:229 | `qualification(root, suite_pin())==0` → `True` | i1.test_lite.Contracts.test_qualification_gate | py3 |
| lite_release_retry | i1/lite_entry.py:93 | `(d/"go").exists() or` → delete | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_setup_only | i1/lite_entry.py:93 | `not logs.get("setup_only")` → `False` | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_listener | i1/lite_entry.py:96 | `(d/"withheld").read_text()==d.name` → `True` | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_attempt_limit | i1/lite.py:109 | `len(prior) < 3` → `len(prior) < 4` | i1.test_lite.Contracts.test_attempts | py3 |
| lite_same_pin | i1/lite.py:114 | `old["attempt"] == n and same` → `old["attempt"] == n` | i1.test_lite.Contracts.test_attempts | py3 |
| lite_classification | i1/lite.py:128 | `logs["error"] is None and logs["exits"] and all(x==0 f…` → `True` | i1.test_lite.Contracts.test_closed | py3 |
| lite_allowance | i1/lite.py:137 | `self.deadline = self.t-2_000_000` → `self.deadline = self.t` | i1.test_lite.Contracts.test_barrier | py3 |
| lite_host | i1/lite.py:166 | `list(sample(child.pid))` → `sample(child.pid)` | i1.test_lite.Contracts.test_barrier | py3 |
| lite_barrier | i1/lite.py:178 | `now()<=limit` → `True` | i1.test_lite.Contracts.test_barrier | py3 |
| lite_drain_peers | i1/lite.py:183 | `now()>self.ends["watchdog_us"]-4000000` → `now()>=self.ends["watchdog_us"]-4000000` | i1.test_lite.Contracts.test_barrier | py3 |
| lite_upload_barrier | i1/lite.py:278 | `c.wait(["upload.ready"])` → `pass` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_role_barrier | i1/lite.py:282 | `c.wait([r+".ready" for r in roles])` → `pass` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_role_fd | i1/lite.py:257 | `role,str(fd),digest(prepared.documents[role+".json"])` → `role,str(fd),digest(prepared.documents["relay.json"])` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_go | i1/lite.py:288 | `os.link(d/"go.staged",d/"go")` → `pass` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_quiet_barrier | i1/lite.py:290 | `c.wait([r+".quiet" for r in roles], c.ends["watchdog_u…` → `pass` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_drain_marker | i1/lite.py:302 | `(d/"drain").touch(exist_ok=False)` → `pass` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_plan_retry | i1/plan.py:151 | `(series,slot) == ("I1-LITE","functional")` → `slot == "functional"` | i1.test_lite.Contracts.test_functional_budget | py3 |
| lite_scope_pin | i1/pins.py:20 | `PLAN/"I1/I1_SCOPE_v3_2.md": "a00ec654cf7331abe95d580d0…` → delete | i1.test_lite.Contracts.test_short_schedule | py3 |
| lite_journal_cut | i1/journal.py:147 | `obj.drain = g(count)+3000000` → `obj.drain = D` | i1.test_lite.Contracts.test_short_schedule | py3 |
| lite_score_cut | i1/score.py:202 | `(("O", getattr(journal,"drain",D)-(D-O)), ("D", getatt…` → `(("O", O), ("D", D))` | i1.test_lite.Contracts.test_short_schedule | py3 |
| lite_pending_ack | i1/settlement.py:124 | `actual<self.retired[stream]` → `actual<=self.retired[stream]` | i1.test_lite.Contracts.test_range_time | py3 |
| lite_proxy_queue | i1/lite_reduce.py:59 | `e["queue_before"]+(0 if e["dropped"] else e["bytes"])` → `e["queue_before"]` | i1.test_lite.Contracts.test_proxy | py3 |
| lite_proxy_service | i1/lite_reduce.py:61 | `e["service_us"]-ctx.t0_us` → `e["received_us"]-ctx.t0_us` | i1.test_lite.Contracts.test_proxy | py3 |
| lite_proxy_drop | i1/lite_reduce.py:60 | `for e in down if e["dropped"]` → `for e in down if not e["dropped"]` | i1.test_lite.Contracts.test_proxy | py3 |
| lite_direct_counts | i1/lite_reduce.py:70 | `require(tx==rx,"carrier residual")` → `require(True,"carrier residual")` | i1.test_lite.Contracts.test_carrier | py3 |
| lite_proxy_counts | i1/lite_reduce.py:73 | `tx==rx+counts["queue_dropped_"+unit]` → `True` | i1.test_lite.Contracts.test_carrier | py3 |
| lite_boot_pin | i1/lite_reduce.py:92 | `x["hash"]==self.master["hashes"][role+".json"]` → `True` | i1.test_lite.Contracts.test_fences | py3 |
| lite_bound_buffers | i1/lite_reduce.py:103 | `x["buffers"]==[8388608]*2` → `True` | i1.test_lite.Contracts.test_fences | py3 |
| lite_readiness | i1/lite_reduce.py:96 | `<=at<=self.n.ctx.t0_us-2000000` → `<=at` | i1.test_lite.Contracts.test_fences | py3 |
| lite_arm_barrier | i1/lite_reduce.py:100 | `self.ready[role]<=at<x["t0"]` → `self.ready[role]<=at<=x["t0"]` | i1.test_lite.Contracts.test_fences | py3 |
| lite_socket_identity | i1/lite_reduce.py:115 | `x["inode"]==arm["inode"]` → `True` | i1.test_lite.Contracts.test_fences | py3 |
| lite_socket_drops | i1/lite_reduce.py:115 | `x["drops"]==arm["drops"]` → `True` | i1.test_lite.Contracts.test_fences | py3 |
| lite_infra_credits | i1/lite_reduce.py:153 | `credit.live.remove(index)` → `pass` | i1.test_lite.Contracts.test_fences | py3 |
| lite_quinn_delta | i1/lite_reduce.py:172 | `if any(delta+undelivered):` → `if False:` | i1.test_lite.Contracts.test_fences | py3 |
| lite_private_truth | i1/lite_reduce.py:41 | `private["masks"]==[m[:len(ledger["pictures"])//3] for …` → `True` | i1.test_lite.Recorded.test_archived_plan | py3 |
| lite_ledger | i1/lite_reduce.py:39 | `encode(ledger)==docs["opportunities.json"]` → `True` | i1.test_lite.Recorded.test_archived_plan | py3 |
| lite_failure | i1/lite_reduce.py:200 | `n.gaps.append(("launcher","abnormal exit"))` → `pass` | i1.test_lite.Recorded.test_failure | py3 |
| lite_load | i1/lite_reduce.py:217 | `n.load(d/role,role)` → `if role!="v2":n.load(d/role,role)` | i1.test_lite.Recorded.test_replay | py3 |
| lite_decision_replay | i1/lite_reduce.py:220 | `n.reconcile()` → `pass` | i1.test_lite.Recorded.test_replay | py3 |
| lite_settlement | i1/lite_reduce.py:230 | `settlement=list(e.settlement.watermarks.items())` → `settlement=[]` | i1.test_lite.Recorded.test_failure | py3 |
| lite_scorer | i1/lite_reduce.py:248 | `[reduce_viewer(journal,v) for v in range(3)]` → `[reduce_viewer(journal,0)]*3` | i1.test_lite.Recorded.test_replay | py3 |
| lite_lag_contract | i1/timing.py:157 | `for i in range(count):` → `for i in range(count-1):` | i1.test_lite_fix.Replay.test_smoke | py3 |
| lite_freeze | i1/timing.py:136 | `decision_offset_us=difference(snap.get("freeze"),sched…` → `decision_offset_us=difference(scheduled,snap.get("free…` | i1.test_lite.Recorded.test_timing | py3 |
| lite_cohorts | i1/lite_reduce.py:255 | `result["delay"]=delays(n,master,rows,result)` → `result["delay"]=[]` | i1.test_lite_fix.Replay.test_sealed | py3 |
| lite_startup | i1/lite_reduce.py:252 | `startup(n,v,e.proxy)) for v in range(3)]` → `startup(n,v,e.proxy)) for v in range(2)]` | i1.test_lite.Recorded.test_replay | py3 |
| lite_qualification_stages | i1/lite.py:86 | `suite.stage(name)` → `pass` | i1.test_lite.Contracts.test_suite_wrapper | py3 |
| lite_qualification_outcome | i1/lite.py:90 | `passed=len(stages)==4` → `passed=False` | i1.test_lite.Contracts.test_suite_wrapper | py3 |
| lite_listener_barrier | i1/lite.py:269 | `c.wait(["listen.ready"])` → `pass` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_release_guard | i1/lite.py:287 | `now()<=c.deadline and not log.first_loss` → `now()>c.deadline and not log.first_loss` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_tls_fd | i1/lite.py:259 | `(fd,) if tls<0 else (fd,tls)` → `(fd,)` | i1.test_lite.Contracts.test_mock_launcher | py3 |
| lite_proxy_spawn | i1/lite.py:274 | `c.spawn("proxy",command)` → `pass` | i1.test_lite.Contracts.test_proxy_bootstrap | py3 |
| lite_proxy_ready | i1/lite.py:275 | `c.wait(["link.ready"])` → `pass` | i1.test_lite.Contracts.test_proxy_bootstrap | py3 |
| lite_proxy_schedule | i1/lite.py:273 | `immutable(d/"schedule.json",spec["steps"])` → `pass` | i1.test_lite.Contracts.test_proxy_bootstrap | py3 |
| lite_proxy_drain | i1/lite.py:295 | `os.kill(child.pid,15)` → `pass` | i1.test_lite.Contracts.test_proxy_bootstrap | py3 |
| lite_socket_quiescence | i1/lite_reduce.py:137 | `<=max(self.quiet.values())<=final["at"]` → `<=max(self.quiet.values())` | i1.test_lite_fix.Replay.test_socket | py3 |
| lite_socket_sequence | i1/lite_reduce.py:145 | `self.socket[tag] = final` → `self.socket[tag] = d` | i1.test_lite.Contracts.test_fences | py3 |
| lite_object_cut | i1/score.py:188 | `("O", getattr(journal,"drain",D)-(D-O)-k.pts)` → `("O", O-k.pts)` | i1.test_lite.Contracts.test_short_schedule | py3 |
| lite_infra_witness | i1/lite_reduce.py:152 | `n.branches.get((tag,stream))==("infra",direction,index)` → `True` | i1.test_lite.Contracts.test_fences | py3 |

## R1 additional sites

| ID | Source | Single edit | Failing assertion | Batch |
|---|---|---|---|---|
| lite_fin_return | T/session/reader.rs:144 | `read_at <= link.drain` → `link.now() <= link.drain` | lite_control_read_return | rs5 |
| lite_fin_event | T/session/reader.rs:145 | `"kind":"control_eof","cursor":self.cursor, "read_at":r…` → `"kind":"control_eof","cursor":self.cursor, "read_at":0` | lite_control_read_return | rs5 |
| lite_eof_span | T/session/reader.rs:110 | `"read_at":read_at,"buffered"` → `"read_at":0,"buffered"` | lite_control_read_return | rs5 |
| lite_raw_cursor | T/session/reader.rs:113 | `link.raw_progress(id,self.cursor);` → delete | lite_partial_reader | rs5 |
| lite_raw_drain | T/session/wiring.rs:395 | `self.draining.send_replace(true);` → delete | lite_partial_reader | rs5 |
| lite_rx_terminal | T/session/wiring.rs:421 | `"drain_stop":drained` → `"drain_stop":false` | lite_partial_reader | rs5 |
| lite_write_wake | T/session/wiring/output.rs:195 | `_=Self::wait(&self.draining)` → `_=std::future::pending::<()>()` | lite_blocked_writer | rs5 |
| lite_suffix_release | T/session/wiring/output.rs:47 | `meter.abandon(key,None,false);` → delete | lite_blocked_writer | rs5 |
| lite_sink_seal | T/i1/record.rs:168 | `let outstanding=Arc::strong_count(&self.sink)!=1;` → `if Arc::strong_count(&self.sink)!=1{return Err("outsta…` | lite_outstanding_sink | rs5 |
| lite_pressure_handler | T/session/wiring.rs:318 | `self.drain_reports(reader,t0,n,None).await` → `Ok(0)` | pressure_commit_without_selector | rs5 |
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
| lite_ticks_join | S/media.rs:67 | `join_generators(pictures,tick_task).await` → `pictures.await` | lite_failure_eight | rs7 |
| lite_skip_objects | S/media.rs:69 | `tracks.lock().unwrap().account_skipped(count,table);` → delete | lite_failure_eight | rs7 |
| lite_skip_event | T/session/wiring/meter.rs:157 | `"skipped":true` → `"skipped":false` | lite_failure_eight | rs7 |
| lite_withheld_run | S/main.rs:284 | `as_deref().ok()==Some(run)` → `is_ok()` | setup_withholding | rs7 |
| lite_withheld_event | S/main.rs:285 | `"kind":"setup_withheld"` → `"kind":"other"` | setup_withholding | rs7 |
| lite_reassembly | T/i1/record.rs:153 | `line.extend_from_slice(raw);` → `line.clear();` | stalled_snapshot_and_sticky_queue_loss | rs5 |
| lite_split_tail | T/i1/record.rs:67 | `tail.bytes[tail.len..tail.len+head].copy_from_slice(&r…` → delete | stalled_snapshot_and_sticky_queue_loss | rs5 |
| lite_retirement | i1/settlement.py:35 | `min(facts.values())` → `max(facts.values())` | i1.test_lite_fix.Replay.test_retire | py3 |
| lite_release_batch | i1/settlement.py:123 | `stream not in self.batch[tag]` → `True` | i1.test_lite_fix.Replay.test_retire | py3 |
| lite_late_release | i1/settlement.py:40 | `self.sampled.pop(stream,())` → `()` | i1.test_lite_fix.Replay.test_retire | py3 |
| lite_quarantine | i1/settlement.py:46 | `del index[tag]` → `pass` | i1.test_lite_fix.Replay.test_retire | py3 |
| lite_peer_cursor | i1/evidence.py:590 | `cursor!=n.cursors[peer,"control"]` → `False` | i1.test_lite_fix.Replay.test_eof | py3 |
| lite_peer_teardown | i1/evidence.py:595 | `n.gaps.append((tag,"EOF peer teardown"))` → `pass` | i1.test_lite_fix.Replay.test_eof | py3 |
| lite_done_required | i1/evidence.py:640 | `n.gaps.append((tag,"missing Done"))` → `pass` | i1.test_lite_fix.Replay.test_eof | py3 |
| lite_socket_fault | i1/lite_reduce.py:143 | `n.faults.append((role,tag,"socket stop order"))` → `pass` | i1.test_lite_fix.Replay.test_socket | py3 |
| lite_socket_base | i1/lite_reduce.py:157 | `super().audit()` → `pass` | i1.test_lite_fix.Replay.test_socket | py3 |
| lite_socket_quarantine | i1/lite_reduce.py:143 | `n.faults.append((role,tag,"socket stop order")) contin…` → `n.faults.append((role,tag,"socket stop order"))` | i1.test_lite_fix.Replay.test_socket | py3 |
| lite_series_root | i1/lite_entry.py:81 | `str(root.resolve())==approval["root"]` → `True` | i1.test_lite_fix.Entry.test_authority | py3 |
| lite_series_identity | i1/lite_entry.py:82 | `approval["identity"]==identity` → `True` | i1.test_lite_fix.Entry.test_authority | py3 |
| lite_series_action | i1/lite_entry.py:82 | `approval["action"]==action` → `True` | i1.test_lite_fix.Entry.test_authority | py3 |
| lite_series_register | i1/lite_entry.py:83 | `approval["register"]==register(root,identity)` → `bool(register(root,identity))` | i1.test_lite_fix.Entry.test_authority | py3 |
| lite_orphan | i1/lite_entry.py:65 | `{p.name for p in root.iterdir() if RUN.fullmatch(p.nam…` → `True` | i1.test_lite_fix.Entry.test_authority | py3 |
| lite_functional_closed | i1/lite_entry.py:78 | `action in ("direct","pressure","step","qualify")` → `True` | i1.test_lite_fix.Entry.test_authority | py3 |
| lite_attempt_digest | i1/lite_entry.py:58 | `row["pin"]==identity` → `True` | i1.test_lite_fix.Entry.test_register | py3 |
| lite_release_history | i1/lite_entry.py:63 | `,d/"go")` → `)` | i1.test_lite_fix.Entry.test_register | py3 |
| lite_archive_history | i1/lite_entry.py:69 | `archives==ids` → `True` | i1.test_lite_fix.Entry.test_register | py3 |
| lite_staged | i1/lite_entry.py:93 | `(d/"go.staged").exists() or` → delete | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_setup_error | i1/lite_entry.py:98 | `logs["error"].splitlines()[-1].startswith("ValueError:…` → `True` | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_setup_role | i1/lite_entry.py:100 | `for role in ["launcher",*exits]:` → `for role in ["launcher"]:` | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_setup_task | i1/lite_entry.py:109 | `(kind!="task_end" or x.get("result") in ("completed","…` → `True` | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_classification_gate | i1/lite.py:126 | `require(premedia(d,logs), "cannot retry")` → `pass` | i1.test_lite_fix.Entry.test_retry | py3 |
| lite_archive_space | i1/lite_entry.py:27 | `d,d.parent/"archive"/d.name,d.parent/` → `d,d.parent/` | i1.test_lite_fix.Entry.test_storage | py3 |
| lite_failure_margin | i1/lite_entry.py:36 | `total+future+RESERVE` → `total+future` | i1.test_lite_fix.Entry.test_storage | py3 |
| lite_export_reserve | i1/lite_reduce.py:271 | `entry.export_room(root/run,output,entry.EXPORT)` → `entry.export_room(root/run,output,0)` | i1.test_lite_fix.Entry.test_storage | py3 |
| lite_supervisor_rss | i1/lite.py:162 | `{"launcher":list(sample(os.getpid()))}` → `{}` | i1.test_lite_fix.Entry.test_storage | py3 |
| lite_export_path | i1/lite_entry.py:44 | `output.resolve().parent==parent` → `True` | i1.test_lite_fix.Entry.test_export_budget | py3 |
| lite_export_inventory | i1/lite_entry.py:27 | `,d.parent/"exports"/d.name)` → `)` | i1.test_lite_fix.Entry.test_export_budget | py3 |
| lite_materialized | i1/lite_reduce.py:275 | `size<=entry.EXPORT` → `True` | i1.test_lite_fix.Entry.test_export_budget | py3 |
| lite_interval_proof | i1/evidence.py:733 | `ok and t+n.ctx.t0_us in self.traffic_samples[tag]` → `ok` | i1.test_lite_fix.Replay.test_bins | py3 |
| lite_rejected_stats | i1/evidence.py:734 | `self.bad_bins&#124;self.settlement.invalid` → `self.settlement.invalid` | i1.test_lite_fix.Replay.test_bins | py3 |
| lite_invalid_range | i1/evidence.py:734 | `self.bad_bins&#124;self.settlement.invalid` → `self.bad_bins` | i1.test_lite_fix.Replay.test_bins | py3 |
| lite_block_commit | i1/evidence.py:473 | `require(x["delta"][:7]==[counters[i] for i in range(7)…` → `if not x.get("inventory"): self.stats[tag].append((x["…` | i1.test_lite_fix.Replay.test_bins | py3 |
| lite_aux_gap | i1/lite_reduce.py:190 | `(scope,"missing or malformed "` → `("unscoped","missing or malformed "` | i1.test_lite_fix.Replay.test_auxiliary | py3 |
| lite_aux_fault | i1/lite_reduce.py:192 | `(scope,None,str(exc))` → `("unscoped",None,str(exc))` | i1.test_lite_fix.Replay.test_auxiliary | py3 |
| lite_aux_launcher | i1/lite_reduce.py:213 | `auxiliary("launcher",release,None)` → `None` | i1.test_lite_fix.Replay.test_auxiliary | py3 |
| lite_aux_inventory | i1/lite_reduce.py:215 | `auxiliary("proxy",lambda:proxy_inventory(ctx),{})` → `{}` | i1.test_lite_fix.Replay.test_auxiliary | py3 |
| lite_schedule_check | i1/lite_reduce.py:56 | `load(ctx.directory/"schedule.json")==steps` → `True` | i1.test_lite_fix.Entry.test_proxy_schedule | py3 |
| lite_wrapper_identity | i1/lite.py:52 | `REPO/"i1_lite.py", REPO/"i1/lite.py",` → `REPO/"i1_lite.py",` | i1.test_lite_fix.Entry.test_suite_identity | py3 |
| lite_verifier_identity | i1/lite.py:52 | `REPO/"i1/lite_entry.py",` → delete | i1.test_lite_fix.Entry.test_suite_identity | py3 |
| lite_interpreter_identity | i1/lite.py:52 | `, Path(sys.executable).resolve())` → `)` | i1.test_lite_fix.Entry.test_suite_identity | py3 |
| lite_verify_suite | i1/lite.py:66 | `entry.verify_stages(path,result,expected,suite,link)` → `pass` | i1.test_lite_fix.Entry.test_qualification_artifacts | py3 |
| lite_protocol_digest | i1/lite_entry.py:129 | `result["protocol"]==sha(path/"protocol.json")` → `True` | i1.test_lite_fix.Entry.test_qualification_artifacts | py3 |
| lite_stage_hashes | i1/lite_entry.py:130 | `result["artifacts"]==artifacts(path,STAGES)` → `True` | i1.test_lite_fix.Entry.test_qualification_artifacts | py3 |
| lite_stage_command | i1/lite_entry.py:140 | `manifest["argv"]==link.command(d,config)` → `True` | i1.test_lite_fix.Entry.test_qualification_artifacts | py3 |
| lite_stage_counts | i1/lite_entry.py:147 | `all(checks[direction][k]==v for k,v in verified[direct…` → `True` | i1.test_lite_fix.Entry.test_qualification_artifacts | py3 |
| lite_pressure_reduce | i1/lite_reduce.py:238 | `e.pressure(e.proxy)` → `({},False)` | i1.test_lite_fix.Replay.test_sealed | py3 |
| lite_joined_commit | i1/timing.py:98 | `difference(commit,sent)` → `difference(commit,scheduled)` | i1.test_lite_fix.Replay.test_sealed | py3 |
| lite_joined_read | i1/timing.py:99 | `difference(read,sent)` → `difference(read,scheduled)` | i1.test_lite_fix.Replay.test_sealed | py3 |
| lite_delay_send | i1/lite_delay.py:27 | `send=row.get("first_app")` → `send=row.get("offered")` | i1.test_lite_fix.Replay.test_delay | py3 |
| lite_delay_gen | i1/lite_delay.py:26 | `generation=row.get("generation",row.get("gen"))` → `generation=row["schedule"]` | i1.test_lite_fix.Replay.test_delay | py3 |
| lite_delay_offer | i1/lite_delay.py:27 | `offer=row.get("offered")` → `offer=row["schedule"]` | i1.test_lite_fix.Replay.test_delay | py3 |
| lite_delay_commit | i1/lite_delay.py:28 | `commit=row.get("commit")` → `commit=row.get("validated")` | i1.test_lite_fix.Replay.test_delay | py3 |
| lite_adjacent | i1/lite_delay.py:65 | `previous=data[j-1]` → `previous=x` | i1.test_lite_fix.Replay.test_delay | py3 |
| lite_cutoff | i1/lite_delay.py:73 | `max(a,b)>cut` → `False` | i1.test_lite_fix.Replay.test_delay | py3 |
| lite_phase | i1/lite_delay.py:146 | `((0,3),(3,9),(9,14))` → `((0,14),)` | i1.test_lite_fix.Replay.test_smoke | py3 |
| lite_load_groups | i1/lite_delay.py:141 | `,("carried","carry")` → delete | i1.test_lite_fix.Replay.test_sealed | py3 |
| lite_diagnostic_order | i1/lite_reduce.py:257 | `sorted(result[field],key=encode)` → `result[field]` | i1.test_lite_fix.Replay.test_diagnostics | py3 |
| lite_carry_identity | i1/lite_delay.py:141 | `("carried","carry")` → `("carried","scheduled")` | i1.test_lite_fix.Replay.test_carry | py3 |
| lite_active_identity | i1/lite_delay.py:141 | `("active","work")` → `("active","scheduled")` | i1.test_lite_fix.Replay.test_carry | py3 |
| lite_scheduled_identity | i1/lite_delay.py:141 | `("scheduled","scheduled")` → `("scheduled","work")` | i1.test_lite_fix.Replay.test_carry | py3 |
| lite_eof_export | i1/lite_reduce.py:227 | `sorted(e.eof.items())` → `[]` | i1.test_lite_fix.Replay.test_sealed | py3 |
| lite_survivors | i1/lite.py:184 | `late or (self.d/"go").is_file()` → `late` | i1.test_lite_fix.Entry.test_survivors | py3 |
| lite_premature_exit | i1/lite.py:187 | `self.early.update(exited)` → `pass` | i1.test_lite_fix.Entry.test_survivors | py3 |
| lite_withhold_marker | i1/lite.py:198 | `marker.write(run)` → `pass` | i1.test_lite_fix.Entry.test_withhold | py3 |
| lite_withhold_log | i1/lite.py:199 | `self.log.put(now(),"setup_withheld","launcher",run=run)` → `pass` | i1.test_lite_fix.Entry.test_withhold | py3 |
| lite_withhold_cause | i1/lite.py:205 | `return "barrier timeout"` → `return None` | i1.test_lite_fix.Entry.test_withhold | py3 |
| lite_suite_authority | i1/lite.py:73 | `entry.authorize(root,"qualify",digest(encode(pin())))` → `pass` | i1.test_lite.Contracts.test_suite_wrapper | py3 |
| lite_protocol_pin | i1/lite.py:91 | `protocol=protocol,artifacts=files` → `protocol=None,artifacts=files` | i1.test_lite.Contracts.test_suite_wrapper | py3 |
| lite_first_error | S/media.rs:34 | `first.and(pictures.await)` → `pictures.await.and(first)` | generator_first_failure | rs7 |
| lite_drain_signal | T/session/wiring.rs:518 | `l.signal_drain();` → delete | pressure_setup_only | rs7 |
| lite_reader_proof | T/session/wiring.rs:453 | `self.drained_io.send_replace(true);` → delete | pressure_setup_only | rs7 |
| lite_branch_reject | i1/evidence.py:145 | `self.bad_batch.add(tag)` → `pass` | i1.test_lite_fix.Entry.test_bad_telemetry | py3 |
| lite_branch_clear | i1/evidence.py:472 | `self.bad_batch.discard(tag)` → `pass` | i1.test_lite_fix.Entry.test_bad_telemetry | py3 |
| lite_bin_alignment | i1/evidence.py:475 | `(x["scheduled"]-n.ctx.t0_us)%10000==0` → `True` | i1.test_lite_fix.Entry.test_bad_telemetry | py3 |
| lite_control_budget | i1/lite_entry.py:31 | `sum(p.stat().st_size for p in controls if p.is_file())` → `0` | i1.test_lite_fix.Entry.test_measured_room | py3 |
| lite_export_lock | i1/lite_reduce.py:265 | `with exclusive(root/"series.lock"):` → `if True:` | i1.test_lite_fix.Entry.test_measured_room | py3 |
