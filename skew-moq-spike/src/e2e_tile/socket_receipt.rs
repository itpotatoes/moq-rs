//! Once-only receipt of the effective socket buffer sizes of an endpoint's own
//! UDP socket. No setsockopt anywhere. The read goes through a duplicate
//! descriptor of the very socket that is moved into the QUIC endpoint: taken
//! just before the move, read once after the endpoint is constructed, and
//! released right after the two reads whether they succeed or fail.
use super::{log::{Endpoint, Row}, publisher_log::PublisherLog};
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
    /// A failed duplicate is recorded by `read`; only getsockname is fatal.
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

/// Production path of both binaries: read with getsockopt on CLOCK_MONOTONIC
/// and emit the one `socket_receipt` row. A failed read is recorded, not fatal.
pub fn record(log: &PublisherLog, probe: SocketProbe, role: Endpoint) {
    let (at, row) = probe.read(role, &Getsockopt, &crate::now_us);
    log.emit(at, row);
}
