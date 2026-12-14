"""Apply once after a6_prepare.py. Only the verified generated path is writable."""
from i1.common import digest, require
from i1.pins import EXPECTED, QUINN

BUFFER = "a58786a40b276fd499ff506d6311395f4a05969adae6948f8d42bab832828d4a"
HOOK = """
type Branch = [u64; 8];
type Span = [u64; 5];
type Query = (Vec<Span>, Vec<Branch>, u64, [u64;8], Option<u64>);
static CLOCK: std::sync::OnceLock<fn() -> u64> = std::sync::OnceLock::new();
std::thread_local! {
    static SET: std::cell::Cell<Option<i32>> = const {std::cell::Cell::new(None)};
    static SAMPLE_CLOCK: std::cell::Cell<Option<fn()->u64>> = const {std::cell::Cell::new(None)};
    static QUERY: std::cell::RefCell<Option<Query>> = const { std::cell::RefCell::new(None) };
    static POLL: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[derive(Default, Debug)]
pub(crate) struct Observation {
    events: std::sync::Mutex<(Vec<Branch>,u64)>,
    counters: [u64; 7],
}

impl Observation {
    pub(crate) fn enabled()->bool{CLOCK.get().is_some()}
    pub(crate) fn record(&mut self, tag: u64, id: u64, next: u64, max: u64, value: u64) {
        if let Some(clock) = CLOCK.get() {
            let (rows, lost) = self.events.get_mut().unwrap();
            if rows.len() < 32768 {
                rows.push([clock(), POLL.with(|v| v.get()), tag, id, next, max, value, rows.len() as u64]);
            } else { *lost += 1; }
        }
    }

    pub(crate) fn deny(&mut self, mask: u64, id: u64) {
        if CLOCK.get().is_none(){return;}
        self.count(mask,id);
    }
    fn count(&mut self, mask:u64, id:u64) {
        if mask == 0 {return;}
        for i in 0..5 {
            self.counters[i] += (mask >> i) & 1;
        }
        self.counters[5] += u64::from(mask.count_ones() > 1);
        self.counters[6] += 1;
        self.record(5, id, 0, 0, mask);
    }

    pub(crate) fn snapshot(&self, flight:u64, mut pending: impl FnMut(u64,u64,u64)->(u64,u64)) {
        if CLOCK.get().is_none() {return;}
        QUERY.with(|query| {
            if let Some((spans, rows, lost, counts, stamp)) = query.borrow_mut().as_mut() {
                counts[..7].copy_from_slice(&self.counters);
                counts[7]=flight;
                *stamp = SAMPLE_CLOCK.with(|c| c.get().map(|clock|clock()));
                for span in spans {
                    let (unsent, retry) = pending(span[0], span[1], span[2]);
                    span[3] = unsent;
                    span[4] = retry;
                }
                let mut guard = self.events.lock().unwrap();
                std::mem::swap(rows, &mut guard.0);
                *lost = guard.1;
            }
        });
    }
}

impl ConnectionStats {
    /// Exercise the same grant, release and reset paths without a live endpoint.
    #[doc(hidden)]
    pub fn i1_credit_probe()->(Vec<Branch>, Vec<Span>){
        Self::i1_clock(||1);
        let s=super::StreamsState::i1_detached();
        let (_,ranges,events,_,_,_)=Self::i1_sample(vec![[2,0,12,0,0],[6,0,12,0,0]],||{
            s.i1_ranges(0); Self::default()
        });
        (events,ranges)
    }
    /// Deterministic offline probe of the observer using detached send state.
    #[doc(hidden)]
    pub fn i1_probe(masks: &[u64], offset:u64, sent:u64, trim:u64,
                    retries:&[(u64,u64)], acks:&[(u64,u64)], query:(u64,u64)) -> ([u64;8], (u64,u64)) {
        let mut obs = Observation::default();
        for mask in masks {obs.count(*mask, 6);}
        let mut counts=[0;8]; counts[..7].copy_from_slice(&obs.counters);
        (counts, super::send_buffer::SendBuffer::i1_probe(offset,sent,trim,retries,acks,query))
    }
    pub(crate) fn i1_installed(priority:i32) {
        if CLOCK.get().is_some() {SET.with(|v| v.set(Some(priority)));}
    }
    /// Synchronous Quinn setter result on this thread, consumed immediately.
    pub fn i1_take_priority()->Option<i32>{ SET.with(|v|v.take()) }
    /// Install the process monotonic clock before endpoint construction.
    pub fn i1_clock(clock: fn() -> u64) {
        let _ = CLOCK.set(clock);
    }
    /// Correlate a synchronous application poll with its branch under the Quinn lock.
    pub fn i1_poll<T>(id: u64, op: impl FnOnce()->T) -> T {
        struct Restore(u64);
        impl Drop for Restore {
            fn drop(&mut self) { POLL.with(|p| p.set(self.0)); }
        }
        let _restore = Restore(POLL.with(|p| p.replace(id)));
        op()
    }
    /// Bits: peer connection, peer stream, local window, congestion, pacing.
    pub fn i1_causes(live: bool, conn: bool, stream: bool, local: bool) -> u64 {
        if !live {return 0;}
        conn as u64 | (stream as u64)<<1 | (local as u64)<<2
    }
    /// Read time under the connection lock, with the same clock as the application.
    pub fn i1_sample_at(clock:fn()->u64, spans: Vec<Span>, op:impl FnOnce()->Self) -> (Self,Vec<Span>,Vec<Branch>,u64,[u64;8],Option<u64>) {
        struct Clear;
        impl Drop for Clear {fn drop(&mut self){SAMPLE_CLOCK.with(|c|c.set(None));}}
        let _clear=Clear;
        SAMPLE_CLOCK.with(|c|c.set(Some(clock)));
        Self::i1_sample(spans,op)
    }
    /// Synchronous stats call only. Each input span is [stream,start,end,0,0].
    pub fn i1_sample(spans: Vec<Span>, op: impl FnOnce()->Self) -> (Self,Vec<Span>,Vec<Branch>,u64,[u64;8],Option<u64>) {
        struct Clear;
        impl Drop for Clear {
            fn drop(&mut self) { QUERY.with(|q| { q.take(); }); }
        }
        QUERY.with(|q| assert!(q.replace(Some((spans,Vec::new(),0,[0;8],None))).is_none()));
        let _clear = Clear;
        let stats = op();
        let (spans, rows, lost, counts, stamp) = QUERY.with(|q| q.take().unwrap());
        (stats, spans, rows, lost, counts, stamp)
    }
}
"""

RANGES = """
    pub(super) fn i1_probe(offset:u64, sent:u64, trim:u64, retries:&[(u64,u64)],
                          acks:&[(u64,u64)], query:(u64,u64))->(u64,u64) {
        let mut s=Self::default();
        s.offset=offset;
        s.unsent=sent;
        s.unacked_len=offset.saturating_sub(trim) as usize;
        for &(a,b) in retries {s.retransmits.insert(a..b);}
        for &(a,b) in acks {s.acks.insert(a..b);}
        s.i1_range(query.0,query.1)
    }
    pub(super) fn i1_range(&self, lo: u64, hi: u64) -> (u64, u64) {
        let first = lo.max(self.offset - self.unacked_len as u64);
        let unsent = hi.min(self.offset).saturating_sub(first.max(self.unsent));
        let mut retry = RangeSet::default();
        for range in self.retransmits.iter() {
            let a = range.start.max(first);
            let b = range.end.min(self.unsent).min(hi);
            if a < b {retry.insert(a..b);}
        }
        for ack in self.acks.iter() {retry.remove(ack);}
        (unsent, retry.iter().map(|r|r.end-r.start).sum())
    }
"""

DELTA = {
    "stats.rs": [
        ("    pub path: PathStats,\n}", "    pub path: PathStats,\n}\n"+HOOK)],
    "send_buffer.rs": [("impl SendBuffer {", "impl SendBuffer {"+RANGES)],
    "streams/state.rs": [
        ("pub struct StreamsState {", """pub struct StreamsState {
    pub(crate) i1: crate::connection::stats::Observation,"""),
        ("local_uni: 0, peak_uni: 0,", "i1: Default::default(),\n            local_uni: 0, peak_uni: 0,"),
        ("let current = &mut self.max[dir as usize];", """self.i1.record(3, dir as u64, self.next[dir as usize], self.max[dir as usize], count);
        let current = &mut self.max[dir as usize];"""),
        ("self.send_streams -= 1;", """if id.initiator() == self.side {
                self.i1.record(4, id.into(), self.next[id.dir() as usize], self.max[id.dir() as usize], id.index());
            }
            self.send_streams -= 1;"""),
        ("impl StreamsState {", """impl StreamsState {
    pub(crate) fn i1_detached()->Self{
        let z=VarInt::from_u32(0);
        let mut s=Self::new(Side::Client,z,z,1024,z,z);
        s.received_max_streams(Dir::Uni,2).unwrap();
        s.received_max_streams(Dir::Uni,1).unwrap();
        s.initial_max_stream_data_uni=1024u32.into();
        s.max_data=1024;
        let state=crate::connection::State::Established;
        let mut pending=Retransmits::default();
        for i in 0..2{
            let id=super::Streams{state:&mut s,conn_state:&state}.open(Dir::Uni).unwrap();
            let mut stream=super::SendStream{id,state:&mut s,pending:&mut pending,conn_state:&state};
            stream.write(&[0;12]).unwrap();
            if i==0{
                s.send.remove(&id);
                s.stream_freed(id,StreamHalf::Send);
            }else{
                // Exercise the actual write branch with all three credits exhausted.
                stream.state.max_data=stream.state.data_sent;
                stream.state.send_window=stream.state.unacked_data;
                stream.state.send.get_mut(&id).unwrap().as_mut().unwrap().max_data=12;
                assert!(stream.write(&[1]).is_err());
                stream.reset(z).unwrap();
            }
        }
        s
    }
    pub(crate) fn i1_ranges(&self, flight:u64) {
        self.i1.snapshot(flight, |raw, lo, hi| {
            let Ok(id) = VarInt::from_u64(raw) else {return (0,0)};
            let Some(Some(stream)) = self.send.get(&StreamId::from(id)) else {return (0,0)};
            if stream.is_reset() {return (0,0);}
            stream.pending.i1_range(lo, hi)
        });
    }
""")],
    "streams/mod.rs": [
        ("stream.priority = priority;", """stream.priority = priority;
        crate::connection::ConnectionStats::i1_installed(stream.priority);"""),
        ("pub fn open(&mut self, dir: Dir) -> Option<StreamId> {", """pub fn open(&mut self, dir: Dir) -> Option<StreamId> {
        let next = self.state.next[dir as usize];
        let max = self.state.max[dir as usize];
        let tag = if self.conn_state.is_closed() {0} else if next >= max {2} else {1};
        self.state.i1.record(tag, dir as u64, next, max, self.state.side as u64);"""),
        ("        if limit == 0 {", """        if crate::connection::stats::Observation::enabled(){
        let cause = crate::connection::ConnectionStats::i1_causes(
            stream.is_writable() && stream.stop_reason.is_none(),
            self.state.max_data <= self.state.data_sent,
            stream.max_data <= stream.pending.offset(),
            self.state.send_window <= self.state.unacked_data);
        self.state.i1.deny(cause, self.id.into());
        }
        if limit == 0 {""")],
    "mod.rs": [
        ('trace!("blocked by congestion control");', 'self.streams.i1.deny(8, 0);\n                        trace!("blocked by congestion control");'),
        ('trace!("blocked by pacing");', 'self.streams.i1.deny(16, 0);\n                        trace!("blocked by pacing");'),
        ("stats.path.cwnd = self.path.congestion.window();", """stats.path.cwnd = self.path.congestion.window();
        self.streams.i1_ranges(self.path.in_flight.bytes);""")],
}


def render(name, data, reverse=False):
    text = data.decode()
    for a, b in (reversed(DELTA[name]) if reverse else DELTA[name]):
        if reverse:
            a, b = b, a
        require(text.count(a) == 1, "unexpected Quinn source "+name)
        text = text.replace(a, b)
    return text.encode()


def prepare():
    files = {}
    for name in DELTA:
        path = QUINN/name
        data = path.read_bytes()
        require(digest(data) == EXPECTED.get(path, BUFFER), "require exact A6 "+name)
        files[path] = render(name, data)
        require(render(name, files[path], True) == data, "reversible")
    for path, data in files.items():
        path.write_bytes(data)
        print(path.relative_to(QUINN), digest(data))
