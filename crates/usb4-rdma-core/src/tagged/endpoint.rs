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

impl Endpoint {
    pub fn new(socket: &Path) -> io::Result<Self> {
        let context = Context::open(socket).map_err(sdk)?;
        let pd = context.alloc_pd();
        let sdk_listener = pd.listen().map_err(sdk)?;
        let address = Address::new(sdk_listener.handle())?;
        let mine_node_id = address.handle()?.node_id;
        #[cfg(target_os = "linux")]
        let local_listener = {
            let socket = SocketAddr::from_abstract_name(address.abstract_name())?;
            UnixListener::bind_addr(&socket)?
        };
        #[cfg(not(target_os = "linux"))]
        let local_listener = {
            use std::os::unix::fs::PermissionsExt;
            let path = local_socket_path(address);
            let _ = std::fs::remove_file(&path);
            let l = UnixListener::bind(&path)?;
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
            l
        };
        local_listener.set_nonblocking(true)?;
        let last_local_accept = Instant::now()
            .checked_sub(Duration::from_millis(1))
            .unwrap_or_else(Instant::now);
        Ok(Self {
            address,
            mine_node_id,
            last_local_accept,
            pd,
            sdk_listener,
            local_listener,
            context,
            peers: Vec::with_capacity(PEERS),
            sessions: Vec::with_capacity(PEERS),
            connecting: Vec::with_capacity(PEERS),
            next_send: 1,
            sends: VecDeque::with_capacity(REQUESTS),
            memory: HostMemory::new(256).map_err(sdk)?,
            rma: VecDeque::with_capacity(REQUESTS),
            rma_scratch: Vec::new(),
            posted: VecDeque::with_capacity(REQUESTS),
            offers: VecDeque::with_capacity(PEERS * CREDITS),
            eager_bytes: vec![0; PEERS * CREDITS * EAGER_LIMIT].into_boxed_slice(),
            free_eager_slots: (0..PEERS * CREDITS).rev().collect(),
            incoming: Vec::with_capacity(REQUESTS),
            completions: VecDeque::with_capacity(REQUESTS),
            failed: false,
            enabled: false,
        })
    }

    pub fn insert(&mut self, address: Address) -> Result<u64, i32> {
        if address.handle().map_err(|_| BAD)?.epoch != self.address.handle().map_err(|_| BAD)?.epoch
        {
            return Err(BAD);
        }
        if let Some(index) = self.peers.iter().position(|p| p.address == address) {
            self.peers[index].removed = false;
            return Ok(index as u64);
        }
        if self.peers.len() == PEERS {
            return Err(AGAIN);
        }
        self.peers.push(Peer {
            address,
            started: None,
            connected: address == self.address,
            removed: false,
            last_offer: 0,
            pending_eager_acks: 0,
            control: VecDeque::with_capacity(CREDITS * 2),
            rma_reply: None,
            reply_bytes: Vec::new(),
        });
        Ok((self.peers.len() - 1) as u64)
    }

    pub fn lookup(&self, address: u64) -> Option<Address> {
        self.peers
            .get(usize::try_from(address).ok()?)
            .filter(|p| !p.removed)
            .map(|p| p.address)
    }

    pub fn remove(&mut self, address: u64) -> Result<(), i32> {
        self.lookup(address).ok_or(BAD)?;
        self.peers[address as usize].removed = true;
        Ok(())
    }

    fn reserve(&self) -> Result<(), i32> {
        if self.failed {
            return Err(IO);
        }
        if !self.enabled {
            return Err(BAD);
        }
        if self.sends.len()
            + self.posted.len()
            + self.incoming.len()
            + self.completions.len()
            + self.rma.len()
            >= REQUESTS
        {
            return Err(AGAIN);
        }
        Ok(())
    }

    pub fn send(&mut self, dst: u64, operation: Recv, inject: bool) -> Result<(), i32> {
        self.reserve()?;
        self.lookup(dst).ok_or(BAD)?;
        let len = operation.buffer.len;
        if len > MAX_MESSAGE || inject && len > INJECT {
            return Err(BAD);
        }
        let bytes = inject.then(|| {
            let mut data = [0; INJECT];
            data[..len].copy_from_slice(operation.buffer.read(0, len));
            data
        });
        let id = self.next_send;
        self.next_send = id.checked_add(1).ok_or(IO)?;
        self.sends.push_back(Send {
            id,
            peer: dst as usize,
            buffer: operation.buffer,
            tag: operation.tag,
            tagged: operation.tagged,
            context: operation.context,
            notify: operation.notify,
            inject: bytes,
            offered: false,
            transmitted: false,
            granted: false,
            cursor: 0,
        });
        Ok(())
    }

    /// Register a writable or readable host mapping.
    ///
    /// # Safety
    /// The caller owns and retains the CPU allocation until deregistration.
    pub unsafe fn register(
        &mut self,
        address: *mut u8,
        len: usize,
        rights: u32,
    ) -> Result<u64, i32> {
        let address = std::ptr::NonNull::new(address).ok_or(BAD)?;
        let access = AccessFlags::from_bits(rights).map_err(|_| BAD)?;
        // SAFETY: the libfabric registration contract retains this host range through deregistration.
        unsafe { self.memory.register(address, len, access) }.map_err(|error| match error {
            crate::Error::Exhausted => AGAIN,
            crate::Error::InvalidArg(_) => BAD,
            _ => IO,
        })
    }

    pub fn deregister(&mut self, key: u64) -> Result<(), i32> {
        self.memory.deregister(key).map_err(|_| BAD)
    }

    pub fn post_rma(&mut self, peer: u64, request: RmaRequest) -> Result<(), i32> {
        self.reserve()?;
        self.lookup(peer).ok_or(BAD)?;
        if request.buffer.len > MAX_MESSAGE
            || request
                .offset
                .checked_add(request.buffer.len as u64)
                .is_none()
        {
            return Err(BAD);
        }
        let id = self.next_send;
        self.next_send = id.checked_add(1).ok_or(IO)?;
        self.rma.push_back(RmaJob::new(id, peer as usize, request));
        Ok(())
    }

    fn finish_rma(&mut self, index: usize, status: i32) {
        if let Some(completion) = self
            .rma
            .remove(index)
            .and_then(|job| job.completion(status))
        {
            self.completions.push_back(completion);
        }
    }

    pub fn recv(&mut self, recv: Recv, peek: bool, claim: bool, discard: bool) -> Result<(), i32> {
        self.reserve()?;
        if recv.source != ANY {
            self.lookup(recv.source).ok_or(BAD)?;
        }
        if recv.buffer.len > MAX_MESSAGE
            || discard && !(peek || claim)
            || claim && recv.context == 0
        {
            return Err(BAD);
        }
        if peek {
            if claim && self.offers.iter().any(|o| o.claim == Some(recv.context)) {
                return Err(BAD);
            }
            if let Some(index) = self.offers.iter().position(|o| o.matches(recv)) {
                let offer = self.offers[index];
                if discard {
                    self.offers.remove(index);
                    self.done(offer).map_err(|_| IO)?;
                } else if claim {
                    self.offers[index].claim = Some(recv.context);
                }
                self.completions
                    .push_back(recv_completion(recv, offer, 0, true));
            } else {
                self.completions.push_back(Completion {
                    context: recv.context,
                    kind: recv_kind(recv.tagged),
                    status: NO_MESSAGE,
                    ..Default::default()
                });
            }
        } else if claim {
            let index = self
                .offers
                .iter()
                .position(|o| o.claim == Some(recv.context))
                .ok_or(BAD)?;
            let offer = self.offers.remove(index).expect("offer exists");
            if discard {
                self.done(offer).map_err(|_| IO)?;
                self.completions
                    .push_back(recv_completion(recv, offer, 0, true));
            } else {
                self.start_receive(offer, recv).map_err(|_| IO)?;
            }
        } else {
            self.posted.push_back(recv);
        }
        Ok(())
    }

    pub fn cancel(&mut self, context: usize) -> Result<(), i32> {
        let index = self
            .posted
            .iter()
            .position(|r| r.context == context)
            .ok_or(NO_MESSAGE)?;
        let recv = self.posted.remove(index).expect("posted receive exists");
        self.completions.push_back(Completion {
            context,
            status: CANCELED,
            kind: recv_kind(recv.tagged),
            ..Default::default()
        });
        Ok(())
    }

    pub fn progress(&mut self) {
        if !self.enabled || self.failed {
            return;
        }
        if let Err(error) = self.drive() {
            eprintln!("usb4 OFI progress: {error}");
            self.failed = true;
            self.completions
                .extend(self.rma.drain(..).filter_map(|job| job.completion(IO)));
            for send in self.sends.drain(..).filter(|send| !send.transmitted) {
                self.completions.push_back(send_completion(&send, IO));
            }
            for recv in self
                .posted
                .drain(..)
                .chain(self.incoming.drain(..).map(|i| i.recv))
            {
                self.completions.push_back(Completion {
                    context: recv.context,
                    kind: recv_kind(recv.tagged),
                    status: IO,
                    ..Default::default()
                });
            }
        }
    }

    fn drive(&mut self) -> io::Result<()> {
        self.connect()?;
        for _ in 0..16 {
            if !self.drive_step()? {
                break;
            }
        }
        Ok(())
    }

    fn drain_matches(&mut self) -> io::Result<bool> {
        let mut matched = false;
        while let Some((rq, msg)) = self.posted.iter().enumerate().find_map(|(rq, r)| {
            self.offers
                .iter()
                .position(|m| m.matches(*r))
                .map(|msg| (rq, msg))
        }) {
            let recv = self.posted.remove(rq).expect("posted receive exists");
            let offer = self.offers.remove(msg).expect("offer exists");
            self.start_receive(offer, recv)?;
            matched = true;
        }
        Ok(matched)
    }

    fn drive_step(&mut self) -> io::Result<bool> {
        let mut active = self.drain_matches()?;
        for index in 0..self.sessions.len() {
            let Some(mut session) = self.sessions[index].take() else {
                continue;
            };
            session.link.progress()?;
            if let Some(peer) = session.peer {
                let eager_acks = session.link.take_ack_eager();
                if eager_acks > 0 {
                    self.retire_eager(peer, eager_acks)?;
                    active = true;
                }
            }
            while let Some(id) = session.link.take_sent_tag() {
                if let Some(send) = self.sends.iter_mut().find(|s| s.id == id && s.notify) {
                    // One-sided RDMA_WRITE_WITH_IMM placed the payload directly in
                    // the peer's receive MR; notify the caller while Done/ack_eager returns credit.
                    self.completions.push_back(send_completion(send, 0));
                    send.transmitted = true;
                    active = true;
                }
            }
            if let Some((header, body)) = session.link.incoming() {
                if let Some(peer) = session.peer {
                    if session.link.is_rdma_ready() {
                        let max_chunk = session.link.payload_capacity();
                        self.inbound(peer, header, body, max_chunk)?;
                        session.link.consume();
                        active = true;
                    }
                } else if let Some((peer, rkey)) = self.verify_hello(&session, header, body)? {
                    session.peer = Some(peer);
                    session.link.set_peer_rkey(rkey);
                    self.peers[peer].connected = true;
                    session.link.consume();
                    active = true;
                }
            }
            if session.peer.is_none() && session.started.elapsed() > CONNECT_TIMEOUT {
                return Err(io::ErrorKind::TimedOut.into());
            }
            let is_usb = session.link.usb_node().is_some();
            if !session.hello_sent && session.link.can_stage() {
                let mut hello = [0u8; HELLO_BYTES];
                hello[..ADDRESS_BYTES].copy_from_slice(&self.address.0);
                hello[ADDRESS_BYTES..HELLO_BYTES]
                    .copy_from_slice(&session.link.local_rx_rkey().to_le_bytes());
                session.link.stage(
                    Header {
                        body: HELLO_BYTES,
                        ..Header::control(Kind::Hello, 0, 0)
                    },
                    &hello,
                )?;
                session.hello_sent = true;
                active = true;
            }
            if is_usb && !session.link.is_rdma_ready() {
                if session.hello_sent && session.peer.is_some() && session.link.idle() {
                    session.link.enable_rdma()?;
                    active = true;
                }
                session.link.progress()?;
            }
            if session.link.is_rdma_ready()
                && let Some(peer) = session.peer
            {
                let mut scheduled = false;
                for _ in 0..4 {
                    if !session.link.can_stage() || !self.schedule(peer, &mut session.link)? {
                        break;
                    }
                    scheduled = true;
                    active = true;
                }
                if scheduled || !session.link.idle() {
                    session.link.progress()?;
                }
            }
            self.sessions[index] = Some(session);
        }

        for i in 0..self.peers.len() {
            if self.peers[i].address == self.address {
                let rma_index = self.rma.iter().position(|job| job.peer == i);
                let rma_id = rma_index.map_or(u64::MAX, |index| self.rma[index].id);
                if let Some(index) = rma_index
                    && !self
                        .sends
                        .iter()
                        .any(|send| send.peer == i && send.id < rma_id)
                {
                    let job = &mut self.rma[index];
                    if let Some(header) = job.prepare(&mut self.rma_scratch, EAGER_LIMIT - 8) {
                        let slave = &mut self.peers[i].reply_bytes;
                        let result = rma::target(
                            &mut self.memory,
                            header,
                            &self.rma_scratch[..header.body],
                            slave,
                            EAGER_LIMIT - 8,
                        )?;
                        if job.complete_chunk(result, &slave[..result.body])? {
                            self.finish_rma(index, result.value as i32);
                        }
                        active = true;
                    }
                }
                let available =
                    CREDITS.saturating_sub(self.offers.iter().filter(|o| o.peer == i).count());
                for send in self
                    .sends
                    .iter_mut()
                    .filter(|s| s.peer == i && !s.offered && s.id < rma_id)
                    .take(available)
                {
                    send.offered = true;
                    self.offers.push_back(Offer {
                        peer: i,
                        id: send.id,
                        tag: send.tag,
                        tagged: send.tagged,
                        len: send.buffer.len,
                        claim: None,
                        eager_slot: None,
                    });
                    active = true;
                }
            }
        }
        if self.drain_matches()? {
            active = true;
        }
        Ok(active)
    }

    fn connect(&mut self) -> io::Result<()> {
        let has_pending_peers = self
            .peers
            .iter()
            .any(|p| !p.connected && !p.removed && p.address != self.address);
        if has_pending_peers {
            let mine_node_id = self.mine_node_id;
            for index in 0..self.peers.len() {
                let addr = self.peers[index].address;
                if addr == self.address || self.peers[index].connected || self.peers[index].removed
                {
                    continue;
                }
                if let Some(started) = self.peers[index].started {
                    if started.elapsed() > CONNECT_TIMEOUT {
                        return Err(io::ErrorKind::TimedOut.into());
                    }
                    continue;
                }
                if self.address < addr {
                    if addr.handle()?.node_id == mine_node_id {
                        #[cfg(target_os = "linux")]
                        let socket = UnixStream::connect_addr(&SocketAddr::from_abstract_name(
                            addr.abstract_name(),
                        )?)?;
                        #[cfg(not(target_os = "linux"))]
                        let socket = UnixStream::connect(local_socket_path(addr))?;
                        self.session(Transport::Unix(check_local(socket)?), Some(index))?;
                    } else {
                        let send = self.context.create_cq().map_err(sdk)?;
                        let recv = self.context.create_cq().map_err(sdk)?;
                        let request = self
                            .pd
                            .begin_connect(&addr.handle()?, &send, &recv)
                            .map_err(sdk)?;
                        self.connecting.push(Connection {
                            peer: Some(index),
                            send,
                            recv,
                            request,
                        });
                    }
                }
                self.peers[index].started = Some(Instant::now());
            }

            let expected = self
                .peers
                .iter()
                .filter(|p| {
                    !p.connected
                        && !p.removed
                        && p.address < self.address
                        && p.address.handle().is_ok_and(|h| h.node_id != mine_node_id)
                })
                .count();
            let accepting = self.connecting.iter().filter(|c| c.peer.is_none()).count();
            let identifying = self
                .sessions
                .iter()
                .flatten()
                .filter(|s| s.expected.is_none() && s.peer.is_none() && s.link.usb_node().is_some())
                .count();
            for _ in accepting + identifying..expected {
                let send = self.context.create_cq().map_err(sdk)?;
                let recv = self.context.create_cq().map_err(sdk)?;
                let request = self.sdk_listener.begin_accept(&send, &recv).map_err(sdk)?;
                self.connecting.push(Connection {
                    peer: None,
                    send,
                    recv,
                    request,
                });
            }
        }
        let mut i = 0;
        while i < self.connecting.len() {
            if let Some(pair) = self.connecting[i].request.poll().map_err(sdk)? {
                let pending = self.connecting.swap_remove(i);
                let usb = Usb::new(&self.pd, pair, pending.send, pending.recv)?;
                self.session(Transport::Usb(Box::new(usb)), pending.peer)?;
            } else {
                i += 1;
            }
        }
        if self.sessions.len() < PEERS {
            let expect_local = self.peers.iter().any(|p| {
                !p.connected
                    && !p.removed
                    && p.address < self.address
                    && p.address
                        .handle()
                        .is_ok_and(|h| h.node_id == self.mine_node_id)
            });
            if expect_local || self.last_local_accept.elapsed() >= Duration::from_micros(500) {
                self.last_local_accept = Instant::now();
                match self.local_listener.accept() {
                    Ok((socket, _)) => self.session(Transport::Unix(check_local(socket)?), None)?,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }

    fn session(&mut self, transport: Transport, expected: Option<usize>) -> io::Result<()> {
        if self.sessions.len() == PEERS {
            return Err(invalid());
        }
        self.sessions.push(Some(Session {
            link: Link::new(transport),
            expected,
            peer: None,
            started: Instant::now(),
            hello_sent: false,
        }));
        Ok(())
    }

    fn verify_hello(
        &self,
        session: &Session,
        h: Header,
        body: &[u8],
    ) -> io::Result<Option<(usize, u64)>> {
        if h.kind != Kind::Hello
            || h.id != 0
            || h.value != 0
            || h.tagged
            || body.len() != HELLO_BYTES
        {
            return Err(invalid());
        }
        let address = Address::parse(body[..ADDRESS_BYTES].try_into().map_err(|_| invalid())?)?;
        let peer_rkey = u64::from_le_bytes(body[ADDRESS_BYTES..HELLO_BYTES].try_into().unwrap());
        let handle = address.handle()?;
        let mine = self.address.handle()?;
        if handle.epoch != mine.epoch
            || match session.link.usb_node() {
                Some(node) => node != handle.node_id || node == mine.node_id,
                None => handle.node_id != mine.node_id,
            }
        {
            return Err(invalid());
        }
        let Some(peer) = self
            .peers
            .iter()
            .position(|p| p.address == address && !p.removed)
        else {
            return Ok(None);
        };
        if self.peers[peer].connected
            || match session.expected {
                Some(expected) => expected != peer || self.address >= address,
                None => address >= self.address,
            }
        {
            return Err(invalid());
        }
        Ok(Some((peer, peer_rkey)))
    }

    fn attach_eager_ack(&mut self, peer: usize, header: &mut Header) {
        let pending = &mut self.peers[peer].pending_eager_acks;
        let ack = (*pending).min(255);
        header.ack_eager = ack as u8;
        *pending -= ack;
    }

    fn retire_eager(&mut self, peer: usize, count: u32) -> io::Result<()> {
        for _ in 0..count {
            let index = self
                .sends
                .iter()
                .position(|s| s.peer == peer && s.offered && s.buffer.len <= EAGER_LIMIT)
                .ok_or_else(invalid)?;
            let send = self.sends.remove(index).expect("eager send exists");
            if send.notify && !send.transmitted {
                self.completions.push_back(send_completion(&send, 0));
            }
        }
        Ok(())
    }

    fn schedule(&mut self, peer: usize, link: &mut Link) -> io::Result<bool> {
        if link.can_send_small()
            && let Some(mut header) = self.peers[peer].control.pop_front()
        {
            self.attach_eager_ack(peer, &mut header);
            link.stage(header, &[])?;
            return Ok(true);
        }
        let outstanding_peer = self.offers.iter().filter(|o| o.peer == peer).count()
            + self
                .incoming
                .iter()
                .filter(|i| i.offer.peer == peer)
                .count();
        let urgent_eager_ack = self.peers[peer].pending_eager_acks >= CREDITS / 2
            || (self.peers[peer].pending_eager_acks > 0
                && outstanding_peer + self.peers[peer].pending_eager_acks >= CREDITS / 2);
        if link.needs_credit_return() || urgent_eager_ack {
            let mut header = Header::control(Kind::Credit, 0, 0);
            self.attach_eager_ack(peer, &mut header);
            link.stage(header, &[])?;
            return Ok(true);
        }
        if let Some(mut reply) = self.peers[peer].rma_reply {
            if reply.status == 0
                && reply.len != 0
                && self
                    .memory
                    .can_read(reply.key, reply.offset, reply.len)
                    .is_err()
            {
                reply.status = ACCESS;
                reply.len = 0;
                self.peers[peer].rma_reply = Some(reply);
            }
            let mut header = reply.header();
            let can_send = if header.body <= EAGER_LIMIT {
                link.can_send_small()
            } else {
                link.can_send_bulk()
            };
            if can_send {
                self.peers[peer].rma_reply = None;
                self.attach_eager_ack(peer, &mut header);
                let memory = &self.memory;
                link.stage_with(header, None, |dst| reply.write_body(memory, dst))?;
                return Ok(true);
            }
        }
        let max_rma = link.payload_capacity().min(RMA_MAX_CHUNK) - 8;
        let rma = self.rma.iter_mut().find(|job| job.peer == peer);
        let rma_id = rma.as_ref().map_or(u64::MAX, |job| job.id);
        if let Some(job) = rma
            && !self
                .sends
                .iter()
                .any(|send| send.peer == peer && send.id < job.id)
            && ((job.next_is_bulk(max_rma) && link.can_send_bulk())
                || (!job.next_is_bulk(max_rma) && link.can_send_small()))
            && let Some((mut header, offset, len)) = job.prepare_header(max_rma)
        {
            self.attach_eager_ack(peer, &mut header);
            // Borrow `job` from `self.rma` after `attach_eager_ack` so the closure reads directly
            // from the user buffer into `link` without an intermediate `rma_scratch` copy.
            let job = self
                .rma
                .iter()
                .find(|job| job.peer == peer && job.id == header.id)
                .expect("prepared RMA job exists");
            link.stage_with(header, None, |dst| {
                job.encode_body(offset, len, dst);
                Ok(())
            })?;
            return Ok(true);
        }
        if link.can_send_bulk()
            && let Some(send) = self
                .sends
                .iter_mut()
                .find(|s| s.peer == peer && s.granted && s.cursor < s.buffer.len)
        {
            let len = link.payload_capacity().min(send.buffer.len - send.cursor);
            let done_offset = send.cursor + len;
            let tag = (send.notify && done_offset == send.buffer.len && link.usb_node().is_some())
                .then_some(send.id);
            let mut header = Header {
                body: len,
                ..Header::control(Kind::Data, send.id, send.cursor as u64)
            };
            let bytes = send.bytes(send.cursor, len);
            let ack = self.peers[peer].pending_eager_acks.min(255);
            header.ack_eager = ack as u8;
            self.peers[peer].pending_eager_acks -= ack;
            link.stage_tagged(header, bytes, tag)?;
            send.cursor = done_offset;
            return Ok(true);
        }
        if link.can_send_small()
            && self
                .sends
                .iter()
                .filter(|s| s.peer == peer && s.offered)
                .count()
                < CREDITS
            && let Some(send) = self
                .sends
                .iter_mut()
                .find(|s| s.peer == peer && !s.offered && s.id < rma_id)
        {
            let len = send.buffer.len;
            if len <= EAGER_LIMIT {
                let tag = (send.notify && link.usb_node().is_some()).then_some(send.id);
                let mut header = Header {
                    kind: Kind::Eager,
                    id: send.id,
                    value: send.tag,
                    tagged: send.tagged,
                    body: len,
                    ..Header::control(Kind::Eager, send.id, send.tag)
                };
                let bytes = send.bytes(0, len);
                let ack = self.peers[peer].pending_eager_acks.min(255);
                header.ack_eager = ack as u8;
                self.peers[peer].pending_eager_acks -= ack;
                link.stage_tagged(header, bytes, tag)?;
                send.offered = true;
                send.granted = true;
                send.cursor = len;
            } else {
                let mut header = Header {
                    kind: Kind::Offer,
                    id: send.id,
                    value: send.tag,
                    tagged: send.tagged,
                    body: 8,
                    ..Header::control(Kind::Offer, send.id, send.tag)
                };
                send.offered = true;
                let ack = self.peers[peer].pending_eager_acks.min(255);
                header.ack_eager = ack as u8;
                self.peers[peer].pending_eager_acks -= ack;
                link.stage(header, &(len as u64).to_le_bytes())?;
            }
            return Ok(true);
        }
        if self.peers[peer].pending_eager_acks > 0 {
            let mut header = Header::control(Kind::Credit, 0, 0);
            self.attach_eager_ack(peer, &mut header);
            link.stage(header, &[])?;
            return Ok(true);
        }
        Ok(false)
    }

    fn inbound(&mut self, peer: usize, h: Header, body: &[u8], max_chunk: usize) -> io::Result<()> {
        match h.kind {
            Kind::Offer | Kind::Eager => {
                let len = if h.kind == Kind::Eager {
                    body.len() as u64
                } else {
                    u64::from_le_bytes(body.try_into().map_err(|_| invalid())?)
                };
                let outstanding = self.offers.iter().filter(|o| o.peer == peer).count()
                    + self
                        .incoming
                        .iter()
                        .filter(|i| i.offer.peer == peer)
                        .count();
                if len > MAX_MESSAGE as u64
                    || h.id <= self.peers[peer].last_offer
                    || outstanding >= CREDITS
                {
                    return Err(invalid());
                }
                self.peers[peer].last_offer = h.id;
                if h.kind == Kind::Eager {
                    if let Some(rq) = self.posted.iter().position(|r| {
                        r.tagged == h.tagged
                            && (r.source == ANY || r.source == peer as u64)
                            && ((h.value ^ r.tag) & !r.ignore) == 0
                            && !self.offers.iter().any(|o| o.matches(*r))
                    }) {
                        let recv = self.posted.remove(rq).expect("posted receive exists");
                        recv.buffer.copy_from(0, body);
                        let offer = Offer {
                            peer,
                            id: h.id,
                            tag: h.value,
                            tagged: h.tagged,
                            len: len as usize,
                            claim: None,
                            eager_slot: None,
                        };
                        let out_of_order = self
                            .offers
                            .iter()
                            .any(|o| o.peer == peer && o.eager_slot.is_some() && o.id < h.id);
                        if out_of_order {
                            self.control(peer, Header::control(Kind::Done, h.id, 0))?;
                        } else {
                            self.peers[peer].pending_eager_acks += 1;
                        }
                        self.complete_receive(recv, offer);
                        return Ok(());
                    }
                    let slot = self.free_eager_slots.pop().ok_or_else(invalid)?;
                    let start = slot * EAGER_LIMIT;
                    self.eager_bytes[start..start + body.len()].copy_from_slice(body);
                    self.offers.push_back(Offer {
                        peer,
                        id: h.id,
                        tag: h.value,
                        tagged: h.tagged,
                        len: len as usize,
                        claim: None,
                        eager_slot: Some(slot),
                    });
                } else {
                    self.offers.push_back(Offer {
                        peer,
                        id: h.id,
                        tag: h.value,
                        tagged: h.tagged,
                        len: len as usize,
                        claim: None,
                        eager_slot: None,
                    });
                }
            }
            Kind::Grant => {
                let send = self
                    .sends
                    .iter_mut()
                    .find(|s| s.peer == peer && s.id == h.id && s.offered && !s.granted)
                    .ok_or_else(|| invalid())?;
                if h.value != send.buffer.len as u64 {
                    return Err(invalid());
                }
                send.granted = true;
            }
            Kind::Done => {
                let index = self
                    .sends
                    .iter()
                    .position(|s| s.peer == peer && s.id == h.id && s.offered)
                    .ok_or_else(|| invalid())?;
                let send = self.sends.remove(index).expect("send exists");
                if send.granted && send.cursor != send.buffer.len || h.value != 0 {
                    return Err(invalid());
                }
                if send.notify && !send.transmitted {
                    self.completions.push_back(send_completion(&send, 0));
                }
            }
            Kind::Data => {
                let index = self
                    .incoming
                    .iter()
                    .position(|i| i.offer.peer == peer && i.offer.id == h.id)
                    .ok_or_else(|| invalid())?;
                let incoming = &mut self.incoming[index];
                if h.value != incoming.cursor as u64
                    || body.len() > incoming.offer.len - incoming.cursor
                {
                    return Err(invalid());
                }
                incoming.recv.buffer.copy_from(incoming.cursor, body);
                incoming.cursor += body.len();
                if incoming.cursor == incoming.offer.len {
                    let incoming = self.incoming.swap_remove(index);
                    self.done(incoming.offer)?;
                    self.complete_receive(incoming.recv, incoming.offer);
                }
            }
            Kind::RmaRead | Kind::RmaWrite => {
                let peer = &mut self.peers[peer];
                if peer.rma_reply.is_some() {
                    return Err(invalid());
                }
                peer.rma_reply = Some(rma::parse_target(&mut self.memory, h, body, max_chunk)?);
            }
            Kind::RmaResult => {
                let index = self
                    .rma
                    .iter()
                    .position(|job| job.peer == peer && job.id == h.id)
                    .ok_or_else(invalid)?;
                if self.rma[index].complete_chunk(h, body)? {
                    self.finish_rma(index, h.value as i32);
                }
            }
            Kind::Credit => {}
            Kind::Hello | Kind::HelloAck => return Err(invalid()),
        }
        Ok(())
    }

    fn start_receive(&mut self, offer: Offer, recv: Recv) -> io::Result<()> {
        if self.peers[offer.peer].address == self.address {
            let index = self
                .sends
                .iter()
                .position(|s| s.id == offer.id)
                .ok_or_else(|| invalid())?;
            let send = self.sends.remove(index).expect("local send exists");
            recv.buffer
                .copy_from(0, send.bytes(0, send.buffer.len.min(recv.buffer.len)));
            if send.notify {
                self.completions.push_back(send_completion(&send, 0));
            }
            self.complete_receive(recv, offer);
        } else if let Some(slot) = offer.eager_slot {
            let start = slot * EAGER_LIMIT;
            recv.buffer
                .copy_from(0, &self.eager_bytes[start..start + offer.len]);
            self.done(offer)?;
            self.complete_receive(recv, offer);
        } else if offer.len == 0 {
            self.done(offer)?;
            self.complete_receive(recv, offer);
        } else {
            self.control(
                offer.peer,
                Header::control(Kind::Grant, offer.id, offer.len as u64),
            )?;
            self.incoming.push(Incoming {
                offer,
                recv,
                cursor: 0,
            });
        }
        Ok(())
    }

    fn done(&mut self, offer: Offer) -> io::Result<()> {
        if self.peers[offer.peer].address == self.address {
            let index = self
                .sends
                .iter()
                .position(|s| s.peer == offer.peer && s.id == offer.id)
                .ok_or_else(invalid)?;
            let send = self.sends.remove(index).expect("local send exists");
            if send.notify {
                self.completions.push_back(send_completion(&send, 0));
            }
        } else if let Some(slot) = offer.eager_slot {
            self.free_eager_slots.push(slot);
            let out_of_order = self
                .offers
                .iter()
                .any(|o| o.peer == offer.peer && o.eager_slot.is_some() && o.id < offer.id);
            if out_of_order {
                self.control(offer.peer, Header::control(Kind::Done, offer.id, 0))?;
            } else {
                self.peers[offer.peer].pending_eager_acks += 1;
            }
        } else {
            self.control(offer.peer, Header::control(Kind::Done, offer.id, 0))?;
        }
        Ok(())
    }

    fn control(&mut self, peer: usize, header: Header) -> io::Result<()> {
        let pending = &mut self.peers[peer].control;
        if pending.len() >= 2 * CREDITS {
            return Err(invalid());
        }
        pending.push_back(header);
        Ok(())
    }

    fn complete_receive(&mut self, recv: Recv, offer: Offer) {
        let overflow = offer.len.saturating_sub(recv.buffer.len);
        if recv.notify || overflow > 0 {
            self.completions
                .push_back(recv_completion(recv, offer, overflow, false));
        }
    }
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
