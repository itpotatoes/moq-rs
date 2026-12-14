"""Single-edit, read-only overlay tests. Run with -I -B and a NEW log directory."""
from pathlib import Path
from tempfile import TemporaryDirectory
import os
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
SESSION = Path("moq-transport/src/session")
QUINN = Path("target/quinn-proto-0.11.13/src/connection")
OUT = SESSION/"wiring/output.rs"
LINK = SESSION/"wiring.rs"
SUB = SESSION/"subscriber.rs"
GATE = SESSION.parent/"i1/gate.rs"
FAN = SESSION.parent/"i1/fanout.rs"
PUB = SESSION/"publisher.rs"
SOCKET=Path("moq-native-ietf/src/i1_socket.rs")

# (file, exact needle, neutral replacement, occurrence for repeated hooks)
MUTATIONS = {
    "namespace_dispatch": (PUB, "let _dispatch=ids.dispatch()?;", "let _dispatch=();", 0),
    "publish_dispatch": (PUB, "let _dispatch=ids.dispatch()?;", "let _dispatch=();", 1),
    "subscribe_dispatch": (SUB, "let dispatch=ids.dispatch()?;", "let dispatch=();"),
    "encode_notification": (SESSION/"mod.rs", "l.encoded(&msg,encoded.is_ok());", "let _=l;"),
    "successful_open": (OUT, "self.opened(alias,u64::from(s.id()),id_group)?;", ""),
    "live_range": (QUINN/"streams/state.rs", "stream.pending.i1_range(lo, hi)", "(0,0)"),
    "raw_accept": (LINK, 'self.event(json!({"kind":"raw_accept","stream":id}));', ""),
    "raw_prefix": (LINK, 'guard.0.event(json!({"kind":"prefix_read","stream":id}));', ""),
    "direct_read": (SESSION/"reader.rs", "if self.trace.is_some() && self.buffer.is_empty()", "if false"),
    "limit_evidence": (SESSION/"request_id.rs", '"peer_limit":send.peer_max', '"peer":send.peer_max'),
    "duplicate_before_allocation": (SUB, "if ids.link().is_some() && self.subscriber_names", "if false && self.subscriber_names"),
    "origin": (LINK, "!Arc::ptr_eq(track,&r.track)", "false"),
    "reader_join": (SUB, "if !r.validated ||", "if false &&"),
    "suffix": (LINK, "if count!=n &&", "if false &&"),
    "child_result": (FAN, 'if failed{return Err("child failure");}', ""),
    "declared_size": (LINK, "if self.catalogue.get().and_then(|t|t.get(&key))!=Some(&n)", "if false"),
    "gate_cursor": (GATE, "self.crossing=Some((key,cursor));", ""),
    "drop_release": (OUT, "g.cancel(key,now)?;", ""),
    "sample_clock": (QUINN/"stats.rs", "SAMPLE_CLOCK.with(|c| c.get().map(|clock|clock()))", "None"),
    "queue_accounting": (SESSION/"wiring/meter.rs", "p[0]+=writer;", ""),
    "observer_correlation": (OUT, "raw::ConnectionStats::i1_poll(poll,", "raw::ConnectionStats::i1_poll(0,"),
    "failure_seal": (SESSION.parent/"i1/record.rs", "if bytes.len()<=RESERVE", "if false"),
    "drain_commit": (LINK, "self.drained(66)?;", ""),
    "terminal_evidence": (LINK, "guard.2=true;", "guard.2=false;", 0),
    "fence_count": (LINK, "let count=all.get(&alias).map_or(0,|s|s.len() as u64);", "let count=0;"),
    "handoff": (OUT, '"kind":"handoff"', '"kind":"missing_handoff"'),
    "priority": (OUT, '"kind":"priority"', '"kind":"missing_priority"'),
    "stop": (OUT, '"kind":"stopped"', '"kind":"missing_stop"'),
    "locked_revocation": (SESSION/"wiring/interlock.rs","lock.lock()?;",""),
    "generator": (SESSION/"wiring/meter.rs",'"kind":"generator"', '"kind":"no_generator"'),
    "gate_input": (FAN,'if valid{"gate_input"}','if valid{"omitted"}'),
    "disconnect": (FAN,'"kind":"disconnect"', '"kind":"omitted"'),
    "receiver_inventory": (LINK,'"kind":"receiver_inventory"', '"kind":"omitted"'),
    "attested": (FAN,"link.attested();",""),
    "suffix_ledger": (LINK,'"kind":"report_suffix"', '"kind":"omitted"'),
    "peer_stop": (SOCKET,"let stopped=s.peer_cut.contains(&t.destination);","let stopped=false;"),
    "send_error": (SOCKET,"        result\n    }\n    fn poll_recv","        Ok(())\n    }\n    fn poll_recv"),
    "unread": (SOCKET,"s.receive(&meta,true)","s.receive(&meta,false)"),
    "fin_serialization": (OUT,"let _meter=self.link.meter.lock().unwrap();",""),
    "gate_poll": (OUT,'"kind":"gate_poll"','"kind":"omitted"'),
    "writer_summary": (OUT,'"kind":"poll_totals"','"kind":"omitted"'),
    "writer_interval": (SESSION/"wiring/meter.rs",'"kind":"writer_interval"','"kind":"omitted"'),
    "control_offer": (SESSION/"writer.rs",'"kind":"control_offer"','"kind":"omitted"'),
    "control_progress": (SESSION/"writer.rs",'"kind":"control_progress"','"kind":"omitted"'),
    "ingress_reservation": (LINK,'"kind":"declared"','"kind":"omitted"'),
    "lease_return": (FAN,'namespace_link.revoke("namespace closed");',''),
    "clone": (FAN,'"kind":"clone_state"','"kind":"omitted"'),
    "charge": (FAN,'"kind":"charge"','"kind":"omitted"'),
    "gate_attach": (FAN,'link.attach_gate(c.owner.clone()).map_err(|_|"gate")?;',''),
    "attestation": (FAN,'"kind":"attestation"','"kind":"omitted"'),
    "media_bound": (SESSION/"wiring/meter.rs","if self.media_bytes+n>96*1024*1024","if false"),
    "opt_in": (SESSION/"request_id.rs","if !self.observing(){return Ok(None);}",""),
    "accept_failure": (LINK,'self.revoke("accept failed");',''),
    "io_abort": (LINK,'if !self.2{self.0.event', 'if false{self.0.event'),
    "wake_registration": (OUT,"gate.wait_writer(key,&w);",""),
    "wake_release": (GATE,"w.wake();",""),
    "pressure_commit": (LINK,"}else if n==120{","}else if false{"),
    "fin": (OUT, '"kind":"fin"', '"kind":"missing_fin"'),
}


def run(dest, names):
    dest.mkdir(mode=0o700)
    files = {ROOT/edit[0] for edit in MUTATIONS.values()}
    originals = {p:p.read_text() for p in files}
    failures = []
    with TemporaryDirectory(dir=dest) as temp:
        scratch = Path(temp)
        env = dict(os.environ, CARGO_TARGET_DIR=str(scratch/"target"), TMPDIR=temp,
                   CARGO_PROFILE_TEST_DEBUG="0", CARGO_PROFILE_DEV_DEBUG="0",
                   CARGO_NET_OFFLINE="true", CARGO_BUILD_JOBS="8", CARGO_INCREMENTAL="1")
        previous = None
        for name in ["clean", *names, "restore"]:
            command = ["bwrap","--ro-bind","/","/","--dev","/dev","--proc","/proc",
                       "--bind",temp,temp]
            changes = {previous:originals[previous]} if previous else {}
            previous = None
            if name in MUTATIONS:
                path, before, after, *occurrence = MUTATIONS[name]
                path = ROOT/path
                source = originals[path]
                matches = list(re.finditer(re.escape(before),source))
                assert len(matches) == (2 if occurrence else 1), name
                m = matches[occurrence[0] if occurrence else 0]
                changes[path] = source[:m.start()]+after+source[m.end():]
                previous = path
            for i,(path,source) in enumerate(changes.items()):
                overlay = scratch/f"{name}-{i}.rs"
                overlay.write_text(source)
                command += ["--ro-bind",str(overlay),str(path)]
            native=name in ("clean","restore") or MUTATIONS[name][0]==SOCKET
            command += ["cargo","test","--offline","--locked","--features","i1","--lib"]
            if native:
                command += ["-p","moq-native-ietf"]
            if name in ("clean","restore") or not native:
                command += ["-p","moq-transport"]
            if not native:
                command += ["session::wiring"]
            command += ["--","--test-threads=1"]
            log = dest/(name+".log")
            with log.open("xb") as handle:
                result = subprocess.run(command, cwd=ROOT, env=env, stdout=handle, stderr=subprocess.STDOUT, timeout=480)
            raw = log.read_text()
            failed = re.findall(r"^test (\S+) \.\.\. FAILED$", raw, re.M)
            ok = (result.returncode != 0 and bool(failed) and "test result: FAILED" in raw
                  if name in MUTATIONS else result.returncode == 0 and "test result: ok" in raw)
            print(name, "ok" if ok else "ERROR", *[s.split("::")[-1] for s in failed], flush=True)
            if not ok:
                failures.append(name)
                if name == "clean":
                    break
    assert all(p.read_text() == content for p, content in originals.items())
    return bool(failures)


if __name__ == "__main__":
    sys.exit(run(Path(sys.argv[1]).resolve(),sys.argv[2:] or list(MUTATIONS)))
