use super::rma::{self, Job as RmaJob, PendingRmaReply, RMA_MAX_CHUNK, Request as RmaRequest};
use super::wire::{
    ADDRESS_BYTES, Address, EAGER_LIMIT, HELLO_BYTES, Header, Kind, Link, MAX_MESSAGE, Transport,
    Usb, invalid, sdk,
};
use crate::{
    AccessFlags, CompletionQueue, ConnectionRequest, Context, Listener, ProtectionDomain,
    host_memory::HostMemory,
};
#[cfg(target_os = "linux")]
use std::os::{linux::net::SocketAddrExt, unix::net::SocketAddr};
use std::{
    collections::VecDeque,
    io,
    os::{
        fd::AsRawFd,
        unix::net::{UnixListener, UnixStream},
    },
    path::Path,
    time::{Duration, Instant},
};

mod ops;
#[allow(unused_imports)]
use ops::*;

const PEERS: usize = 8;

const REQUESTS: usize = 256;

const CREDITS: usize = 32;

pub const ANY: u64 = u64::MAX;

pub const INJECT: usize = 256;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

pub const AGAIN: i32 = 1;

pub const BAD: i32 = 2;

pub const IO: i32 = 3;

pub const NO_MESSAGE: i32 = 4;

pub const CANCELED: i32 = 5;

pub const TRUNCATED: i32 = 6;

pub const ACCESS: i32 = 7;

#[derive(Clone, Copy, Default)]
#[repr(C)]
pub struct Completion {
    pub context: usize,
    pub address: u64,
    pub tag: u64,
    pub len: usize,
    pub overflow: usize,
    pub kind: u32,
    pub status: i32,
}

#[derive(Clone, Copy)]
pub struct Buffer {
    addr: usize,
    pub(crate) len: usize,
}

impl Buffer {
    /// Borrow host bytes for an asynchronous tagged or RMA operation.
    ///
    /// # Safety
    /// The caller retains the CPU mapping through all uses of this buffer. Reads
    /// and writes require the corresponding access and synchronization.
    pub unsafe fn from_raw(address: usize, len: usize) -> Option<Self> {
        if (address == 0 && len != 0)
            || len > isize::MAX as usize
            || address.checked_add(len).is_none()
        {
            None
        } else {
            Some(Self { addr: address, len })
        }
    }

    pub(crate) fn copy_from(self, offset: usize, bytes: &[u8]) {
        let count = self.len.saturating_sub(offset).min(bytes.len());
        if count != 0 {
            // SAFETY: OFI borrows this writable buffer until completion. The
            // slice comes from an owned transport buffer or injection buffer.
            unsafe { std::ptr::copy(bytes.as_ptr(), (self.addr as *mut u8).add(offset), count) };
        }
    }

    pub(crate) fn read(&self, offset: usize, len: usize) -> &[u8] {
        if len == 0 {
            return &[];
        }
        // SAFETY: callers retain read access to the submitted buffer until
        // completion. This slice is used only during a progress call.
        unsafe { std::slice::from_raw_parts((self.addr as *const u8).add(offset), len) }
    }
}

pub struct Send {
    id: u64,
    peer: usize,
    buffer: Buffer,
    tag: u64,
    tagged: bool,
    context: usize,
    notify: bool,
    inject: Option<[u8; INJECT]>,
    offered: bool,
    transmitted: bool,
    granted: bool,
    cursor: usize,
}

impl Send {
    fn bytes(&self, offset: usize, len: usize) -> &[u8] {
        match &self.inject {
            Some(bytes) => &bytes[offset..offset + len],
            None => self.buffer.read(offset, len),
        }
    }
}

#[derive(Clone, Copy)]
pub struct Recv {
    pub source: u64,
    pub tag: u64,
    pub ignore: u64,
    pub tagged: bool,
    pub buffer: Buffer,
    pub context: usize,
    pub notify: bool,
}

#[derive(Clone, Copy)]
struct Offer {
    peer: usize,
    id: u64,
    tag: u64,
    tagged: bool,
    len: usize,
    claim: Option<usize>,
    eager_slot: Option<usize>,
}

impl Offer {
    fn matches(self, recv: Recv) -> bool {
        self.claim.is_none()
            && self.tagged == recv.tagged
            && (recv.source == ANY || recv.source == self.peer as u64)
            && ((self.tag ^ recv.tag) & !recv.ignore) == 0
    }
}

struct Incoming {
    offer: Offer,
    recv: Recv,
    cursor: usize,
}

struct Peer {
    address: Address,
    started: Option<Instant>,
    connected: bool,
    removed: bool,
    last_offer: u64,
    pending_eager_acks: usize,
    control: VecDeque<Header>,
    rma_reply: Option<PendingRmaReply>,
    reply_bytes: Vec<u8>,
}

struct Connection {
    peer: Option<usize>,
    send: CompletionQueue,
    recv: CompletionQueue,
    request: ConnectionRequest,
}

struct Session {
    link: Link,
    expected: Option<usize>,
    peer: Option<usize>,
    started: Instant,
    hello_sent: bool,
}

pub struct Endpoint {
    pub address: Address,
    mine_node_id: u32,
    last_local_accept: Instant,
    pd: ProtectionDomain,
    sdk_listener: Listener,
    local_listener: UnixListener,
    context: Context,
    peers: Vec<Peer>,
    sessions: Vec<Option<Session>>,
    connecting: Vec<Connection>,
    next_send: u64,
    sends: VecDeque<Send>,
    memory: HostMemory,
    rma: VecDeque<RmaJob>,
    rma_scratch: Vec<u8>,
    posted: VecDeque<Recv>,
    offers: VecDeque<Offer>,
    eager_bytes: Box<[u8]>,
    free_eager_slots: Vec<usize>,
    incoming: Vec<Incoming>,
    pub completions: VecDeque<Completion>,
    pub failed: bool,
    pub enabled: bool,
}

#[cfg(not(target_os = "linux"))]
impl Drop for Endpoint {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(local_socket_path(self.address));
    }
}

#[cfg(not(target_os = "linux"))]
fn local_socket_path(address: Address) -> std::path::PathBuf {
    std::path::PathBuf::from(format!("/tmp/{}.sock", address.abstract_name()))
}

fn check_local(socket: UnixStream) -> io::Result<UnixStream> {
    let uid = usb4_stream_hal::os::peer_uid(socket.as_raw_fd())?;
    // SAFETY: geteuid has no preconditions.
    if uid != unsafe { libc::geteuid() } {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    socket.set_nonblocking(true)?;
    Ok(socket)
}

fn recv_kind(tagged: bool) -> u32 {
    if tagged { 3 } else { 1 }
}

fn recv_completion(recv: Recv, offer: Offer, overflow: usize, peek: bool) -> Completion {
    Completion {
        context: recv.context,
        address: offer.peer as u64,
        tag: offer.tag,
        len: if peek {
            offer.len
        } else {
            offer.len - overflow
        },
        overflow,
        kind: recv_kind(recv.tagged),
        status: if overflow > 0 { TRUNCATED } else { 0 },
    }
}

fn send_completion(send: &Send, status: i32) -> Completion {
    Completion {
        context: send.context,
        address: send.peer as u64,
        tag: send.tag,
        len: send.buffer.len,
        kind: if send.tagged { 4 } else { 2 },
        status,
        ..Default::default()
    }
}
