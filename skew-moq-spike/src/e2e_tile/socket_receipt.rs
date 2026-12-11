//! Once-only receipt of the effective socket buffer sizes of an endpoint's own
//! UDP socket. No setsockopt anywhere. The read goes through a duplicate
//! descriptor of the very socket that is moved into the QUIC endpoint: taken
//! just before the move, read once after the endpoint is constructed, and
//! released right after the two reads whether they succeed or fail. The
//! binary supplies the row to its log's reserved head (seq 1).
use super::log::{Endpoint, Row};
use std::{io, net::{SocketAddr, UdpSocket}, os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd}};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BufferOption { Receive, Send }
impl BufferOption {
    pub fn name(self) -> &'static str { match self { Self::Receive => "SO_RCVBUF", Self::Send => "SO_SNDBUF" } }
    fn raw(self) -> libc::c_int { match self { Self::Receive => libc::SO_RCVBUF, Self::Send => libc::SO_SNDBUF } }
}

/// Injectable for socket-free tests; production uses [`Getsockopt`].
pub trait OptionReader { fn get(&self, fd: BorrowedFd<'_>, option: BufferOption) -> io::Result<u64>; }

/// getsockopt(SOL_SOCKET, SO_RCVBUF | SO_SNDBUF): the kernel's value, raw and
/// unscaled (on Linux the doubled effective size).
pub struct Getsockopt;
impl OptionReader for Getsockopt {
    fn get(&self, fd: BorrowedFd<'_>, option: BufferOption) -> io::Result<u64> {
        let mut value: libc::c_int = 0;
        let mut length = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: fd is a live borrowed descriptor; value/length point to
        // locals of the sizes passed.
        let rc = unsafe { libc::getsockopt(fd.as_raw_fd(), libc::SOL_SOCKET, option.raw(),
            (&mut value as *mut libc::c_int).cast(), &mut length) };
        if rc != 0 { return Err(io::Error::last_os_error()); }
        if length as usize != std::mem::size_of::<libc::c_int>() {
            return Err(io::Error::other(format!("unexpected option length {length}")));
        }
        u64::try_from(value).map_err(|_| io::Error::other(format!("negative option value {value}")))
    }
}

/// A duplicate of the endpoint socket's descriptor, held from just before the
/// socket moves into the QUIC endpoint until the one read (or until dropped).
pub struct SocketProbe<D: AsFd = OwnedFd> { held: Result<D, String>, local_addr: SocketAddr }
impl SocketProbe<OwnedFd> {
    /// Call with `&config.socket` immediately before `quic::Endpoint::new(config)`.
    /// A failed duplicate is recorded by `read`; only getsockname is fatal (an
    /// error before any receipt exists). The receiver uses `capture` with the
    /// address it already looked up.
    pub fn of_udp(socket: &UdpSocket) -> io::Result<Self> { Ok(Self::capture(socket.as_fd(), socket.local_addr()?)) }
    pub fn capture(fd: BorrowedFd<'_>, local_addr: SocketAddr) -> Self {
        Self { held: fd.try_clone_to_owned().map_err(|error| format!("dup: {error}")), local_addr }
    }
}
impl<D: AsFd> SocketProbe<D> {
    /// Each option is read exactly once; the duplicate is dropped before this
    /// returns, on success and on error. Returns the row and its time
    /// (`read_end_us`).
    pub fn read(self, role: Endpoint, reader: &dyn OptionReader, now: &dyn Fn() -> u64) -> (u64, Row) {
        let Self { held, local_addr } = self;
        let local_addr = local_addr.to_string();
        let descriptor = match held {
            Ok(descriptor) => descriptor,
            Err(error) => {
                let at = now();
                return (at, Row::SocketReceipt { role, so_rcvbuf_bytes: None, so_sndbuf_bytes: None,
                    read_start_us: at, read_end_us: at, local_addr, error: Some(error) });
            }
        };
        let read_start_us = now();
        let receive = reader.get(descriptor.as_fd(), BufferOption::Receive);
        let send = reader.get(descriptor.as_fd(), BufferOption::Send);
        let read_end_us = now();
        drop(descriptor);
        let errors: Vec<String> = [(BufferOption::Receive, &receive), (BufferOption::Send, &send)].into_iter()
            .filter_map(|(option, result)| result.as_ref().err().map(|e| format!("{}: {e}", option.name()))).collect();
        (read_end_us, Row::SocketReceipt { role, so_rcvbuf_bytes: receive.ok(), so_sndbuf_bytes: send.ok(),
            read_start_us, read_end_us, local_addr, error: (!errors.is_empty()).then(|| errors.join("; ")) })
    }
}

/// Production read of both binaries: getsockopt on CLOCK_MONOTONIC, once.
/// Returns `(read_end_us, row)` for the log's reserved head; the publisher
/// holds it until its binding row exists. A failed read is recorded, not fatal.
pub fn read_once(probe: SocketProbe, role: Endpoint) -> (u64, Row) {
    probe.read(role, &Getsockopt, &crate::now_us)
}

#[cfg(test)]
mod tests {
    //! Pipes stand in for the socket: no test binds, connects or listens.
    use super::*;
    use std::{cell::{Cell, RefCell}, io::Read, sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering::SeqCst}}};
    use crate::e2e_tile::{log::{LogRecord, Row}, publisher_log::{LogOutput, PublisherLog}};

    /// Scripted reader: results per option, the call sequence, and whether the
    /// held descriptor was still alive at each call.
    struct Fake { receive: Result<u64, i32>, send: Result<u64, i32>, calls: RefCell<Vec<BufferOption>>,
        drops: Arc<AtomicUsize>, alive: RefCell<Vec<bool>>, write_through: bool }
    impl Fake {
        fn new(receive: Result<u64, i32>, send: Result<u64, i32>, drops: Arc<AtomicUsize>) -> Self {
            Self { receive, send, calls: RefCell::new(Vec::new()), drops, alive: RefCell::new(Vec::new()), write_through: false }
        }
    }
    impl OptionReader for Fake {
        fn get(&self, fd: BorrowedFd<'_>, option: BufferOption) -> io::Result<u64> {
            self.calls.borrow_mut().push(option);
            self.alive.borrow_mut().push(self.drops.load(SeqCst) == 0);
            if self.write_through {
                // SAFETY: fd is live for this call; one byte from a static.
                assert_eq!(unsafe { libc::write(fd.as_raw_fd(), b"x".as_ptr().cast(), 1) }, 1);
            }
            match option { BufferOption::Receive => self.receive, BufferOption::Send => self.send }.map_err(io::Error::from_raw_os_error)
        }
    }
    /// A held descriptor that counts its own release.
    struct Counted { fd: OwnedFd, drops: Arc<AtomicUsize> }
    impl AsFd for Counted { fn as_fd(&self) -> BorrowedFd<'_> { self.fd.as_fd() } }
    impl Drop for Counted { fn drop(&mut self) { self.drops.fetch_add(1, SeqCst); } }
    fn ticking() -> impl Fn() -> u64 { let t = Cell::new(100); move || { let v = t.get(); t.set(v + 1); v } }
    fn local() -> SocketAddr { "127.0.0.1:4443".parse().unwrap() }
    fn nonblocking(reader: &std::io::PipeReader) {
        // SAFETY: fcntl on a live descriptor owned by `reader`.
        unsafe {
            let flags = libc::fcntl(reader.as_raw_fd(), libc::F_GETFL);
            assert!(flags >= 0 && libc::fcntl(reader.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) == 0);
        }
    }
    fn fields(row: Row) -> (Endpoint, Option<u64>, Option<u64>, u64, u64, String, Option<String>) {
        let Row::SocketReceipt { role, so_rcvbuf_bytes, so_sndbuf_bytes, read_start_us, read_end_us, local_addr, error } = row
            else { panic!("not a socket receipt: {row:?}") };
        (role, so_rcvbuf_bytes, so_sndbuf_bytes, read_start_us, read_end_us, local_addr, error)
    }

    #[test]
    fn each_option_is_read_once_and_the_descriptor_is_released_on_success_and_on_error() {
        let cases = [(Ok(212_992), Ok(425_984)), (Err(libc::EBADF), Ok(425_984)), (Ok(212_992), Err(libc::ENOPROTOOPT)),
            (Err(libc::ENOTSOCK), Err(libc::ENOTSOCK))];
        for (receive, send) in cases {
            for role in [Endpoint::Publisher, Endpoint::Receiver] {
                let drops = Arc::new(AtomicUsize::new(0));
                let (_reader, writer) = std::io::pipe().unwrap();
                let probe = SocketProbe { held: Ok(Counted { fd: OwnedFd::from(writer), drops: drops.clone() }), local_addr: local() };
                let fake = Fake::new(receive, send, drops.clone());
                let (at, row) = probe.read(role, &fake, &ticking());
                assert_eq!(drops.load(SeqCst), 1, "{receive:?}/{send:?}: released exactly once, before read returns");
                assert_eq!(*fake.calls.borrow(), [BufferOption::Receive, BufferOption::Send], "each option exactly once");
                assert_eq!(*fake.alive.borrow(), [true, true], "both reads go through the held descriptor");
                let (r, rcv, snd, start, end, addr, error) = fields(row);
                assert_eq!((r, start, end, at, addr.as_str()), (role, 100, 101, 101, "127.0.0.1:4443"));
                assert_eq!((rcv, snd), (receive.ok(), send.ok()), "raw values, unscaled");
                assert_eq!(error.is_some(), receive.is_err() || send.is_err(), "error exactly when a value is null");
                let error = error.unwrap_or_default();
                assert_eq!(error.contains("SO_RCVBUF"), receive.is_err(), "{error}");
                assert_eq!(error.contains("SO_SNDBUF"), send.is_err(), "{error}");
            }
        }
    }

    #[test]
    fn a_failed_duplicate_is_recorded_and_no_option_is_read() {
        let drops = Arc::new(AtomicUsize::new(0));
        let fake = Fake::new(Ok(1), Ok(1), drops);
        let probe: SocketProbe<OwnedFd> = SocketProbe { held: Err("dup: Too many open files (os error 24)".into()), local_addr: local() };
        let (at, row) = probe.read(Endpoint::Publisher, &fake, &ticking());
        assert!(fake.calls.borrow().is_empty());
        let (_, rcv, snd, start, end, _, error) = fields(row);
        assert_eq!((rcv, snd, start, end, at, error.as_deref()), (None, None, 100, 100, 100, Some("dup: Too many open files (os error 24)")));
    }

    #[test]
    fn the_real_duplicate_is_the_same_open_descriptor_and_is_closed_by_the_read() {
        let (mut reader, writer) = std::io::pipe().unwrap();
        let probe = SocketProbe::capture(writer.as_fd(), local());
        drop(writer);
        nonblocking(&reader);
        let mut byte = [0u8; 4];
        assert_eq!(reader.read(&mut byte).unwrap_err().kind(), io::ErrorKind::WouldBlock, "the duplicate keeps the write end open");
        let mut fake = Fake::new(Ok(7), Ok(9), Arc::new(AtomicUsize::new(0)));
        fake.write_through = true;
        let (_, row) = probe.read(Endpoint::Publisher, &fake, &ticking());
        assert_eq!(reader.read(&mut byte).unwrap(), 2, "both reads reached the captured descriptor");
        assert_eq!(&byte[..2], b"xx");
        assert_eq!(reader.read(&mut byte).unwrap(), 0, "end of file: the duplicate was closed by the read");
        assert_eq!(fields(row).1, Some(7));
    }

    #[test]
    fn real_getsockopt_on_a_non_socket_records_both_errors_and_releases_the_duplicate() {
        let (mut reader, writer) = std::io::pipe().unwrap();
        let probe = SocketProbe::capture(writer.as_fd(), local());
        drop(writer);
        let (at, row) = probe.read(Endpoint::Receiver, &Getsockopt, &crate::now_us);
        let (_, rcv, snd, start, end, _, error) = fields(row);
        let error = error.expect("a failed read is recorded");
        let code = format!("os error {}", libc::ENOTSOCK);
        assert_eq!((rcv, snd), (None, None));
        assert!(error.starts_with("SO_RCVBUF: ") && error.contains("; SO_SNDBUF: ") && error.matches(&code).count() == 2, "{error}");
        assert!(start <= end && end == at);
        nonblocking(&reader);
        assert_eq!(reader.read(&mut [0u8; 1]).unwrap(), 0, "released after the failed reads");
    }

    #[derive(Clone, Default)]
    struct Memory(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Memory {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> { self.0.lock().unwrap().extend_from_slice(bytes); Ok(bytes.len()) }
        fn flush(&mut self) -> io::Result<()> { Ok(()) }
    }
    impl LogOutput for Memory { fn sync_all(&mut self) -> io::Result<()> { Ok(()) } }

    #[test]
    fn production_read_fills_the_receivers_reserved_head_even_when_the_read_fails() {
        let memory = Memory::default();
        let log = PublisherLog::with_output_and_head(Box::new(memory.clone()), "synthetic-receipt", Endpoint::Receiver).unwrap();
        let (_reader, writer) = std::io::pipe().unwrap();
        let (at, row) = read_once(SocketProbe::capture(writer.as_fd(), "[::]:40000".parse().unwrap()), Endpoint::Receiver);
        log.supply_head(at, row).unwrap();
        log.open(Row::Opening { source_commit: "a".repeat(40), catalogue_sha256: "b".repeat(64), pose_sha256: "c".repeat(64),
            t0_us: 4_000_000, arm: crate::e2e_tile::contract::Arm::T, host_clock_id: "synthetic".into(), clock: "CLOCK_MONOTONIC".into(),
            max_request_id: crate::e2e_tile::contract::MAX_REQUEST_ID, policies: crate::e2e_tile::log::EnginePolicies::clarification4() }).unwrap();
        assert!(log.close(1, true).unwrap(), "a recorded read failure is not a measurement error");
        let text = String::from_utf8(memory.0.lock().unwrap().clone()).unwrap();
        let rows: Vec<LogRecord> = text.lines().map(|l| LogRecord::from_json_line(l).unwrap()).collect();
        assert_eq!(rows.len(), 3);
        let (role, _, _, _, end, addr, error) = fields(rows[1].row.clone());
        assert_eq!((rows[1].seq, rows[1].processing_ordinal, role, rows[1].t_us, addr.as_str()), (1, 1, Endpoint::Receiver, end, "[::]:40000"));
        assert!(error.is_some());
    }
}
