"""Reversible, opt-in delta on *verified* I1, including its detached probes.

Run python -B -m i2.capture.quinn apply after the two original preparations.
Use restore before i1_check.py. No change to the archive, lock or I1 pins.
"""
import sys

from i1.common import digest, require
from i1.pins import OBSERVED, QUINN

SOURCE = QUINN.parent
BASE = {"connection/"+k: v for k, v in OBSERVED.items()}
BASE["endpoint.rs"] = "3e24fe2f9ff4202b4dbdc47810a59287dfc5a148c4a2bcef14616547246e2242"

OBSERVER = """
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
static I2: AtomicBool = AtomicBool::new(false);
static ORDER:AtomicU64=AtomicU64::new(1);
static NEXT: AtomicU64 = AtomicU64::new(1);
// A role owns at most four sessions. Preserve unflushed branches at actual
// destruction, including control, handshake and close. No IO or async work.
type Tail = (u64,u64,Vec<Branch>,u64,[u64;7],[u64;4]);
static ENDED: std::sync::Mutex<(Vec<Tail>,u64)> = std::sync::Mutex::new((Vec::new(),0));

impl ConnectionStats {
    /// Install the monotonic observer before constructing any I2 endpoint.
    pub fn i2_enable(clock:fn()->u64)->bool {
        Self::i1_clock(clock);
        I2.store(true,Ordering::Release);
        true
    }
    /// This delta counts a handed-off application close in frame_tx.
    pub fn i2_reply_handoff()->bool {true}
    /// Shared with the journal while the application meter lock is held.
    pub fn i2_order()->u64 {
        if !I2.load(Ordering::Acquire){return 0;}
        ORDER.fetch_add(1,Ordering::SeqCst)
    }
    /// Collect once after dropping all sessions and joining the runtime.
    pub fn i2_disposals()->(Vec<Tail>,u64) {
        std::mem::take(&mut *ENDED.lock().unwrap())
    }
    #[doc(hidden)]
    pub fn i2_probe() {
        let mut s = super::StreamsState::i1_detached();
        s.i2_probe_frames();
    }
}
impl Drop for Observation {
    fn drop(&mut self) {
        if self.id == 0 {return;}
        let (rows,lost) = std::mem::take(self.events.get_mut().unwrap());
        let mut end = ENDED.lock().unwrap();
        if end.0.len() >= 4 {end.1+=1;return;}
        end.0.push((self.id,CLOCK.get().unwrap()(),rows,lost,self.counters,self.udp));
    }
}
impl Observation {
    pub(crate) fn i2_new()->Self {
        let mut s=Self::default();
        if I2.load(Ordering::Acquire) {
            s.id=NEXT.fetch_add(1,Ordering::Relaxed);
            s.record(12,s.id,0,0,0);
        }
        s
    }
    pub(crate) fn i2(&mut self,tag:u64,id:u64,lo:u64,hi:u64,value:u64) {
        if self.id!=0 {self.record(tag,id,lo,hi,value);}
    }
    pub(crate) fn i2_udp(&mut self,stats:&ConnectionStats){
        if self.id!=0 {
            self.udp=[stats.udp_tx.bytes,stats.udp_tx.datagrams,stats.udp_rx.bytes,stats.udp_rx.datagrams];
        }
    }
}
"""

PROBE = """
    pub(crate) fn i2_probe_frames(&mut self) {
        self.received_max_streams(Dir::Uni,3).unwrap();
        let state=crate::connection::State::Established;
        let mut pending=Retransmits::default();
        let id=super::Streams{state:self,conn_state:&state}.open(Dir::Uni).unwrap();
        self.max_data=1024;
        self.send_window=1024;
        let mut stream=super::SendStream{id,state:self,pending:&mut pending,conn_state:&state};
        stream.write(&[0;90]).unwrap();
        stream.finish().unwrap();
        let mut buf=Vec::new();
        let m=self.write_stream_frames(&mut buf,1200,true);
        let frame=m.iter().find(|x|x.id==id).unwrap().clone();
        self.retransmit(frame.clone());
        self.received_ack_of(frame);
    }
"""

EDITS = {
    "connection/stats.rs": [
        ("pub(crate) struct Observation {", "pub(crate) struct Observation {\n    id:u64,udp:[u64;4],pub(super) i2_reply_pending:bool,"),
        ("value, rows.len() as u64]);",
         "value, (ConnectionStats::i2_order()<<16) | rows.len() as u64]);"),
        ("type Branch = [u64; 8];", "type Branch = [u64; 8];\n"+OBSERVER),
    ],
    "connection/streams/state.rs": [
        # Rust fields drop in declaration order. The tail cannot escape before
        # the last actual send state and pending queue have been destroyed.
        ("pub struct StreamsState {\n    pub(crate) i1: crate::connection::stats::Observation,\n", "pub struct StreamsState {\n"),
        ("    receive_window_shrink_debt: u64,\n}",
         "    receive_window_shrink_debt: u64,\n    pub(crate) i1: crate::connection::stats::Observation,\n}"),
        ("i1: Default::default(),", "i1: crate::connection::stats::Observation::i2_new(),"),
        ("impl StreamsState {", "impl StreamsState {"+PROBE),
        ("let meta = frame::StreamMeta { id, offsets, fin };",
         """self.i1.i2(7,id.into(),offsets.start,offsets.end,fin as u64);
            let meta = frame::StreamMeta { id, offsets, fin };"""),
        ("stream.pending.retransmit(frame.offsets);",
         """self.i1.i2(8,frame.id.into(),frame.offsets.start,frame.offsets.end,frame.fin as u64);
        stream.pending.retransmit(frame.offsets);"""),
        ("if !stream.ack(frame) {", """self.i1.i2(9,id.into(),frame.offsets.start,frame.offsets.end,frame.fin as u64);
        if !stream.ack(frame) {"""),
        ("stream.pending.retransmit_all_for_0rtt();",
         "self.i1.i2(13,0,0,0,0);\n                stream.pending.retransmit_all_for_0rtt();"),
    ],
    "connection/streams/mod.rs": [
        ("self.state.data_sent += written.bytes as u64;", """let end=stream.pending.offset();
        self.state.i1.i2(6,self.id.into(),end-written.bytes as u64,end,0);
        self.state.data_sent += written.bytes as u64;"""),
        ("stream.reset();", """stream.reset();
        self.state.i1.i2(10,self.id.into(),0,stream.pending.offset(),error_code.into_inner());"""),
    ],
    "connection/mod.rs": [
        ("                if !self.close {", """                // Quinn 0.11.9 drive_transmit polls us again only after try_send
                // succeeds. Pending and WouldBlock retain the original transmit,
                // and a hard error exits the driver. Count only a handed-off reply.
                if mem::take(&mut self.streams.i1.i2_reply_pending) {
                    self.stats.frame_tx.connection_close += 1;
                }
                if !self.close {"""),
        ("            pad_datagram_to_mtu |=", """            // RFC 9000 §10.2.1, RFC 9002 §§2, 7, 7.7. The first unpadded
            // 1-RTT application close carries only CONNECTION_CLOSE and
            // possibly ACKs. Queued STREAM data cannot enter this packet.
            // Leave anti-amplification, handshake and repeat limits in place.
            if close && space_id == SpaceId::Data && self.spaces[space_id].crypto.is_some()
                && !self.config.pad_to_mtu && num_datagrams == 0
                && self.stats.frame_tx.connection_close == 0
                && matches!(self.state, State::Closed(state::Closed { reason: Close::Application(_) }))
            {
                ack_eliciting = false;
            }
            pad_datagram_to_mtu |="""),
        ("                                reason.encode(buf, max_frame_size)", """                                if space_id == SpaceId::Data && matches!(reason, Close::Application(_)) {
                                    self.streams.i1.i2_reply_pending = true;
                                }
                                reason.encode(buf, max_frame_size)"""),
        ("impl Connection {", """impl Connection {
    pub(crate) fn i2_initial(&mut self,len:usize) {
        self.streams.i1.i2(11,0,0,len as u64,1);
    }"""),
        ("self.stats.udp_rx.bytes += first_decode.len() as u64;",
         """self.stats.udp_rx.bytes += first_decode.len() as u64;
                self.streams.i1.i2_udp(&self.stats);"""),
        ("self.stats.udp_rx.bytes += data.len() as u64;", """self.stats.udp_rx.bytes += data.len() as u64;
                    self.streams.i1.i2_udp(&self.stats);"""),
        *[(indent+expr, indent+expr+"\n"+indent+"self.streams.i1.i2_udp(&self.stats);")
          for indent, expr in [(" "*20, "self.stats.udp_tx.on_sent(1, buf.len());"),
                               (" "*8, "self.stats.udp_tx.on_sent(num_datagrams as u64, buf.len());"),
                               ("\n"+" "*8, "self.stats.udp_tx.on_sent(1, buf.len());")]],
    ],
    "endpoint.rs": [
        ("pub struct Incoming {\n", "pub struct Incoming {\n    i2_datagram_len:usize,\n"),
        ("Some(DatagramEvent::NewConnection(Incoming {\n",
         "Some(DatagramEvent::NewConnection(Incoming {\n            i2_datagram_len:datagram_len,\n"),
        ("match conn.handle_first_packet(", """conn.i2_initial(incoming.i2_datagram_len);
        match conn.handle_first_packet("""),
    ],
}


def render(name, data, reverse=False):
    source = data.decode()
    for a, b in (reversed(EDITS.get(name, ())) if reverse else EDITS.get(name, ())):
        if reverse:
            a, b = b, a
        require(source.count(a) == 1, "unexpected source "+name+" "+repr(a[:70]))
        source = source.replace(a, b)
    return source.encode()


def prepare(mode):
    require(mode in ("apply", "restore", "check"), "mode")
    outputs = {}
    for name, pin in BASE.items():
        path = SOURCE/name
        data = path.read_bytes()
        original = data if mode == "apply" else render(name, data, True)
        require(digest(original) == pin, "I1 pin "+name)
        new = render(name, original)
        require(render(name, new, True) == original and (mode == "apply" or data == new), "roundtrip")
        outputs[path] = original if mode == "restore" else new
    for path, data in outputs.items():
        if mode != "check" and path.read_bytes() != data:
            path.write_bytes(data)
        print(digest(data), path.relative_to(SOURCE))


if __name__ == "__main__":
    prepare(sys.argv[1])
